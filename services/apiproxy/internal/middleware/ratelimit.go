package middleware

import (
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/greymass/roborovski/libraries/server"
	"github.com/greymass/roborovski/services/apiproxy/internal/metrics"
	"golang.org/x/time/rate"
)

const bucketIdleTTL = 10 * time.Minute

type bucket struct {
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

func (b *Buckets) reserve(client string, now time.Time) (*rate.Reservation, time.Duration) {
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
	bk.lastSeen = now
	b.mu.Unlock()

	res := bk.limiter.ReserveN(now, 1)
	if delay := res.DelayFrom(now); delay > 0 {
		res.CancelAt(now)
		return nil, delay
	}
	return res, 0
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
	now    func() time.Time
}

func NewRateLimiter(global *Buckets, route RouteBuckets) *RateLimiter {
	return &RateLimiter{global: global, route: route, now: time.Now}
}

func (rl *RateLimiter) allow(r *http.Request) (string, time.Duration) {
	client := ClientBucket(r)
	now := rl.now()
	var routeRes *rate.Reservation
	if rl.route != nil {
		if buckets := rl.route(r); buckets != nil {
			var wait time.Duration
			if routeRes, wait = buckets.reserve(client, now); routeRes == nil {
				return "route", wait
			}
		}
	}
	if _, wait := rl.global.reserve(client, now); wait > 0 {
		if routeRes != nil {
			routeRes.CancelAt(now)
		}
		return "global", wait
	}
	return "", 0
}

func (rl *RateLimiter) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if limit, wait := rl.allow(r); limit != "" {
			metrics.RateLimitExceeded.WithLabelValues(RouteLabel(r), limit).Inc()
			w.Header().Set("Retry-After", strconv.Itoa(max(1, int(math.Ceil(wait.Seconds())))))
			server.WriteError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}
