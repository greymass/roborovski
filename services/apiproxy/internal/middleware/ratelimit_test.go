package middleware

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func limited(global *Buckets, routes map[string]*Buckets, c *clock) http.Handler {
	rl := NewRateLimiter(global, func(r *http.Request) *Buckets { return routes[r.URL.Path] })
	rl.now = c.now
	return rl.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
}

func hit(h http.Handler, path, peer string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodGet, path, nil)
	r.RemoteAddr = peer
	h.ServeHTTP(rec, r)
	return rec
}

func TestGlobalLimitSpansRoutes(t *testing.T) {
	c := &clock{t: time.Unix(1000, 0)}
	h := limited(NewBuckets(1), nil, c)
	for i, path := range []string{"/a", "/b"} {
		if rec := hit(h, path, "198.51.100.1:1"); rec.Code != http.StatusOK {
			t.Fatalf("request %d: status %d", i, rec.Code)
		}
	}
	rec := hit(h, "/c", "198.51.100.1:1")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d, want 429", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After %q, want 1", got)
	}
	if rec := hit(h, "/a", "198.51.100.2:1"); rec.Code != http.StatusOK {
		t.Fatalf("other client: status %d", rec.Code)
	}
}

func TestRouteLimitSpendsNoGlobalToken(t *testing.T) {
	c := &clock{t: time.Unix(1000, 0)}
	global := NewBuckets(2)
	h := limited(global, map[string]*Buckets{"/slow": NewBuckets(1)}, c)
	for i := 0; i < 2; i++ {
		if rec := hit(h, "/slow", "198.51.100.1:1"); rec.Code != http.StatusOK {
			t.Fatalf("slow %d: status %d", i, rec.Code)
		}
	}
	for i := 0; i < 5; i++ {
		if rec := hit(h, "/slow", "198.51.100.1:1"); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("slow over route cap %d: status %d", i, rec.Code)
		}
	}
	for i := 0; i < 2; i++ {
		if rec := hit(h, "/fast", "198.51.100.1:1"); rec.Code != http.StatusOK {
			t.Fatalf("fast %d: status %d; route rejections spent global tokens", i, rec.Code)
		}
	}
	if rec := hit(h, "/fast", "198.51.100.1:1"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("global cap: status %d", rec.Code)
	}
}

func TestGlobalRejectionReturnsRouteToken(t *testing.T) {
	c := &clock{t: time.Unix(1000, 0)}
	route := NewBuckets(1)
	h := limited(NewBuckets(1), map[string]*Buckets{"/r": route}, c)
	hit(h, "/other", "198.51.100.1:1")
	hit(h, "/other", "198.51.100.1:1")
	if rec := hit(h, "/r", "198.51.100.1:1"); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status %d, want global 429", rec.Code)
	}
	c.t = c.t.Add(2 * time.Second)
	for i := 0; i < 2; i++ {
		if rec := hit(h, "/r", "198.51.100.1:1"); rec.Code != http.StatusOK {
			t.Fatalf("route %d: status %d", i, rec.Code)
		}
	}
}

func TestRetryAfterRoundsUp(t *testing.T) {
	c := &clock{t: time.Unix(1000, 0)}
	h := limited(NewBuckets(1), map[string]*Buckets{}, c)
	hit(h, "/a", "198.51.100.1:1")
	hit(h, "/a", "198.51.100.1:1")
	c.t = c.t.Add(100 * time.Millisecond)
	rec := hit(h, "/a", "198.51.100.1:1")
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("Retry-After %q, want 1", got)
	}
}

func TestIdleBucketsEvictedActiveKept(t *testing.T) {
	b := NewBuckets(1)
	start := time.Unix(1000, 0)
	b.reserve("idle", start)
	b.reserve("busy", start)
	for m := 1; m <= 12; m++ {
		b.reserve("busy", start.Add(time.Duration(m)*time.Minute))
	}
	if n := b.size(); n != 1 {
		t.Fatalf("%d buckets, want only busy", n)
	}
	if _, ok := b.buckets["busy"]; !ok {
		t.Fatal("active bucket evicted")
	}
}

func TestConcurrentFirstRequestsShareBucket(t *testing.T) {
	b := NewBuckets(5)
	now := time.Unix(1000, 0)
	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := 0
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if res, _ := b.reserve("c", now); res != nil {
				mu.Lock()
				allowed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if allowed != 10 {
		t.Fatalf("%d allowed, want burst of 10", allowed)
	}
}
