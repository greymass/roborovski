package middleware

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/greymass/roborovski/services/apiproxy/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func testResolver(path string) (string, bool) {
	if strings.HasPrefix(path, "/metrics-route/") {
		return "/metrics-route/", true
	}
	return "", false
}

func TestClientMetricsLabelByRouteNotPath(t *testing.T) {
	h := MetricsMiddleware(testResolver, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if RouteLabel(r) == metrics.UnmatchedRoute {
			http.NotFound(w, r)
			return
		}
		w.Write([]byte("ok"))
	}))
	for _, path := range []string{"/metrics-route/a", "/metrics-route/b", "/nowhere-1", "/nowhere-2"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	if got := testutil.ToFloat64(metrics.RequestsTotal.WithLabelValues("/metrics-route/", "GET", "200")); got != 2 {
		t.Errorf("route count = %v, want 2", got)
	}
	if got := testutil.ToFloat64(metrics.RequestsTotal.WithLabelValues(metrics.UnmatchedRoute, "GET", "404")); got != 2 {
		t.Errorf("unmatched count = %v, want 2", got)
	}
}

func TestClientMetricsBoundTheMethodLabel(t *testing.T) {
	h := MetricsMiddleware(testResolver, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("BREW", "/metrics-route/x", nil))
	if got := testutil.ToFloat64(metrics.RequestsTotal.WithLabelValues("/metrics-route/", "other", "200")); got != 1 {
		t.Errorf("other-method count = %v, want 1", got)
	}
}

func TestRateLimitCounterLabelsRouteAndLimit(t *testing.T) {
	c := &clock{t: time.Unix(0, 0)}
	routeBuckets := NewBuckets(1)
	rl := NewRateLimiter(NewBuckets(1000), func(r *http.Request) *Buckets {
		if RouteLabel(r) == "/metrics-route/" {
			return routeBuckets
		}
		return nil
	})
	rl.now = c.now
	h := MetricsMiddleware(testResolver, rl.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})))
	for range 3 {
		hit(h, "/metrics-route/x", "192.0.2.1:1")
	}
	if got := testutil.ToFloat64(metrics.RateLimitExceeded.WithLabelValues("/metrics-route/", "route")); got != 1 {
		t.Errorf("route-limit 429s = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.RequestsTotal.WithLabelValues("/metrics-route/", "GET", "429")); got != 1 {
		t.Errorf("429s in client metrics = %v, want 1", got)
	}

	global := NewRateLimiter(NewBuckets(1), nil)
	global.now = c.now
	g := MetricsMiddleware(testResolver, global.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})))
	for range 3 {
		hit(g, "/elsewhere", "192.0.2.2:1")
	}
	if got := testutil.ToFloat64(metrics.RateLimitExceeded.WithLabelValues(metrics.UnmatchedRoute, "global")); got != 1 {
		t.Errorf("global-limit 429s = %v, want 1", got)
	}
}

func TestConcurrencyMetrics(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	h := ConcurrencyMiddleware(1, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-release
	}))
	rejected := testutil.ToFloat64(metrics.ConcurrencyRejected)
	done := make(chan struct{})
	go func() {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
		close(done)
	}()
	<-entered
	if got := testutil.ToFloat64(metrics.RequestsInFlight); got != 1 {
		t.Errorf("in flight = %v, want 1", got)
	}
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
	if got := testutil.ToFloat64(metrics.ConcurrencyRejected) - rejected; got != 1 {
		t.Errorf("rejections = %v, want 1", got)
	}
	close(release)
	<-done
	if got := testutil.ToFloat64(metrics.RequestsInFlight); got != 0 {
		t.Errorf("in flight = %v after release, want 0", got)
	}
}

func TestClientMetricsUseFinalStatus(t *testing.T) {
	rec := &statusRecorder{ResponseWriter: httptest.NewRecorder()}
	rec.WriteHeader(http.StatusEarlyHints)
	rec.WriteHeader(http.StatusGatewayTimeout)
	if rec.status != http.StatusGatewayTimeout {
		t.Fatalf("recorded %d", rec.status)
	}
}
