package middleware

import (
	"math"
	"net/http"
	"net/netip"
	"strconv"
	"sync"
	"time"

	"github.com/greymass/roborovski/libraries/server"
	"github.com/greymass/roborovski/services/apiproxy/internal/metrics"
	"golang.org/x/time/rate"
)

const bucketIdleTTL = 10 * time.Minute

type bucket struct {
	mu       sync.Mutex
	limiter  *rate.Limiter
	lastSeen time.Time
}

type Buckets struct {
	limit     rate.Limit
	burst     int
	mu        sync.Mutex
	buckets   map[string]*bucket
	lastSweep time.Time
}

func NewBuckets(perSecond int) *Buckets {
	return &Buckets{
		limit:   rate.Limit(perSecond),
		burst:   perSecond * 2,
		buckets: make(map[string]*bucket),
	}
}

func (b *Buckets) get(client string, now time.Time) *bucket {
	b.mu.Lock()
	if now.Sub(b.lastSweep) >= bucketIdleTTL {
		for key, bk := range b.buckets {
			if now.Sub(bk.lastSeen) >= bucketIdleTTL {
				delete(b.buckets, key)
			}
		}
		b.lastSweep = now
	}
	bk, ok := b.buckets[client]
	if !ok {
		bk = &bucket{limiter: rate.NewLimiter(b.limit, b.burst)}
		b.buckets[client] = bk
	}
	if now.After(bk.lastSeen) {
		bk.lastSeen = now
	}
	b.mu.Unlock()
	return bk
}

func (b *bucket) wait(now time.Time) time.Duration {
	missing := 1 - b.limiter.TokensAt(now)
	if missing <= 0 {
		return 0
	}
	return time.Duration(math.Ceil(missing * float64(time.Second) / float64(b.limiter.Limit())))
}

func (b *Buckets) size() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.buckets)
}

type RouteBuckets func(r *http.Request) *Buckets

type RateLimiter struct {
	global *Buckets
	route  RouteBuckets
	exempt []netip.Prefix
	now    func() time.Time
}

func NewRateLimiter(global *Buckets, route RouteBuckets) *RateLimiter {
	return &RateLimiter{global: global, route: route, now: time.Now}
}

func (rl *RateLimiter) Exempt(prefixes []netip.Prefix) {
	rl.exempt = prefixes
}

func (rl *RateLimiter) isExempt(r *http.Request) bool {
	if len(rl.exempt) == 0 {
		return false
	}
	addr, ok := clientAddr(r)
	if !ok {
		return false
	}
	for _, prefix := range rl.exempt {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func (rl *RateLimiter) allow(r *http.Request) (string, time.Duration) {
	client := ClientBucket(r)
	global := rl.global.get(client, rl.now())
	// Check and spend both tokens together for this client.
	global.mu.Lock()
	defer global.mu.Unlock()
	now := rl.now()
	var route *bucket
	if rl.route != nil {
		if buckets := rl.route(r); buckets != nil {
			route = buckets.get(client, now)
			if delay := route.wait(now); delay > 0 {
				return "route", delay
			}
		}
	}
	if delay := global.wait(now); delay > 0 {
		return "global", delay
	}
	global.limiter.AllowN(now, 1)
	if route != nil {
		route.limiter.AllowN(now, 1)
	}
	return "", 0
}

func (rl *RateLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rl.isExempt(r) {
			next.ServeHTTP(w, r)
			return
		}
		if limit, wait := rl.allow(r); limit != "" {
			metrics.RateLimitExceeded.WithLabelValues(RouteLabel(r), limit).Inc()
			w.Header().Set("Retry-After", strconv.Itoa(max(1, int(math.Ceil(wait.Seconds())))))
			server.WriteError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}
