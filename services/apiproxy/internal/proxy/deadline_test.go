package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/greymass/roborovski/services/apiproxy/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type deadlineRecorder struct {
	deadline time.Time
	ok       bool
}

func (d *deadlineRecorder) RoundTrip(r *http.Request) (*http.Response, error) {
	d.deadline, d.ok = r.Context().Deadline()
	return nil, errors.New("recorded")
}

func errorBody(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	if got := rec.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
		t.Errorf("Content-Type = %q", got)
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body %q: %v", rec.Body.String(), err)
	}
	return body["error"]
}

func TestRouteTimeoutIsTheWholeRequestDeadline(t *testing.T) {
	p := NewProxy(false)
	if err := p.AddBackend("/account", "", "http://127.0.0.1:1", 60, 0, nil, CircuitSettings{Threshold: 100, OpenDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	backend := p.routes[0].Backend
	if backend.Transport.ResponseHeaderTimeout != 0 {
		t.Errorf("ResponseHeaderTimeout = %v, want none", backend.Transport.ResponseHeaderTimeout)
	}
	rt := &deadlineRecorder{}
	backend.ReverseProxy.Transport = rt
	start := time.Now()
	p.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/account/a/activity", nil))
	if !rt.ok {
		t.Fatal("backend request had no deadline")
	}
	if got := rt.deadline.Sub(start); got < 59*time.Second || got > 61*time.Second {
		t.Fatalf("deadline %v after start, want 60s", got)
	}
}

func TestMissedDeadlineReturnsJSON504(t *testing.T) {
	release := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == healthPath {
			return
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer backend.Close()
	defer close(release)

	p := NewProxy(false)
	if err := p.AddBackend("/account", "", backend.URL, 1, 0, nil, CircuitSettings{Threshold: 1, OpenDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	start := time.Now()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/account/a/activity", nil))
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("request took %v with a 1s timeout", elapsed)
	}
	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("status %d, want 504", rec.Code)
	}
	if msg := errorBody(t, rec); msg != "backend timeout" {
		t.Errorf("error = %q", msg)
	}
	if got := testutil.ToFloat64(metrics.BackendRequestsTotal.WithLabelValues(backend.URL, "504")); got != 1 {
		t.Errorf("backend 504 count = %v", got)
	}
	time.Sleep(50 * time.Millisecond)
	if p.routes[0].Backend.Circuit.IsOpen() {
		t.Fatal("a slow query with a healthy probe opened the circuit")
	}
}

func TestDeadlineCoversTheResponseBody(t *testing.T) {
	release := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == healthPath {
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"partial":`))
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer backend.Close()
	defer close(release)

	p := NewProxy(false)
	if err := p.AddBackend("/account", "", backend.URL, 1, 0, nil, CircuitSettings{Threshold: 100, OpenDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	start := time.Now()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/account/a/activity", nil))
	if rec.Code != http.StatusGatewayTimeout || errorBody(t, rec) != "backend timeout" {
		t.Fatalf("stalled response: %d %s", rec.Code, rec.Body)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("stalled body held the request for %v with a 1s timeout", elapsed)
	}
	if got := testutil.ToFloat64(metrics.BackendRequestsTotal.WithLabelValues(backend.URL, "504")); got != 1 {
		t.Errorf("backend 504 count = %v", got)
	}
}

func TestBackendFailureReturnsJSON502(t *testing.T) {
	p := NewProxy(false)
	addr := closedAddress(t)
	if err := p.AddBackend("/account", "", addr, 5, 0, nil, CircuitSettings{Threshold: 100, OpenDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/account/a/activity", nil))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status %d, want 502", rec.Code)
	}
	if msg := errorBody(t, rec); msg != "bad gateway" {
		t.Errorf("error = %q", msg)
	}
	if got := testutil.ToFloat64(metrics.BackendRequestsTotal.WithLabelValues(addr, "502")); got != 1 {
		t.Errorf("backend 502 count = %v", got)
	}
}

func TestCacheAndBackendMetricsAreLabelled(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{}`))
	}))
	defer backend.Close()

	p := NewProxy(true)
	if err := p.AddBackend("/metrics-test/", ".json", backend.URL, 5, 60, nil, CircuitSettings{Threshold: 100, OpenDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	route := "/metrics-test/*.json"
	hits, misses := testutil.ToFloat64(metrics.CacheHits.WithLabelValues(route)), testutil.ToFloat64(metrics.CacheMisses.WithLabelValues(route))
	for range 3 {
		p.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/metrics-test/x.json", nil))
	}
	if got := testutil.ToFloat64(metrics.CacheMisses.WithLabelValues(route)) - misses; got != 1 {
		t.Errorf("misses = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.CacheHits.WithLabelValues(route)) - hits; got != 2 {
		t.Errorf("hits = %v, want 2", got)
	}
	if got := testutil.ToFloat64(metrics.BackendRequestsTotal.WithLabelValues(backend.URL, "200")); got != 1 {
		t.Errorf("backend requests = %v, want 1 (cache hits never reach the backend)", got)
	}
}

func TestValidationRejectionIsLabelledByRoute(t *testing.T) {
	p := NewProxy(false)
	cfg := &ValidatorConfig{AllowedQueryParams: []string{"limit"}}
	if err := p.AddBackend("/validated/", "", "http://127.0.0.1:1", 5, 0, cfg, CircuitSettings{Threshold: 100, OpenDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	p.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/validated/anything-a-client-sends?bogus=1", nil))
	if got := testutil.ToFloat64(metrics.ValidationRejected.WithLabelValues("/validated/", "query")); got != 1 {
		t.Errorf("rejections for route = %v, want 1", got)
	}
}

func TestCircuitGaugeAndProbeCounter(t *testing.T) {
	probe := &fakeProbe{results: []error{errors.New("down"), nil}}
	c := NewCircuit("gauge-test", CircuitSettings{Threshold: 1, OpenDuration: 10 * time.Millisecond}, probe.probe)
	c.probeGap = 5 * time.Millisecond
	gauge := metrics.CircuitBreakerOpen.WithLabelValues("gauge-test")
	if got := testutil.ToFloat64(gauge); got != 0 {
		t.Fatalf("gauge = %v before opening", got)
	}
	c.Record(OutcomeSuspect)
	if got := testutil.ToFloat64(gauge); got != 1 {
		t.Fatalf("gauge = %v while open", got)
	}
	waitFor(t, "circuit to close", func() bool { return !c.IsOpen() })
	if got := testutil.ToFloat64(gauge); got != 0 {
		t.Fatalf("gauge = %v after closing", got)
	}
	if got := testutil.ToFloat64(metrics.BackendProbesTotal.WithLabelValues("gauge-test", "fail")); got != 1 {
		t.Errorf("failed probes = %v, want 1", got)
	}
	if got := testutil.ToFloat64(metrics.BackendProbesTotal.WithLabelValues("gauge-test", "ok")); got != 2 {
		t.Errorf("good probes = %v, want 2", got)
	}
}

func TestPartialBackendResponse(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		status  int
		message string
	}{
		{"timeout", context.DeadlineExceeded, 504, "backend timeout"},
		{"truncated", io.ErrUnexpectedEOF, 502, "bad gateway"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := NewProxy(true)
			if err := p.AddBackend("/account", "", "http://backend", 1, 10, nil, CircuitSettings{Threshold: 1, OpenDuration: time.Hour}); err != nil {
				t.Fatal(err)
			}
			b := p.routes[0].Backend
			probe := &fakeProbe{results: []error{errors.New("down")}}
			b.Circuit.probe = probe.probe
			b.ReverseProxy.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				body := io.MultiReader(strings.NewReader("partial"), errorReader{tc.err})
				return &http.Response{Request: r, StatusCode: 200, Header: http.Header{"Content-Length": {"100"}}, Body: io.NopCloser(body)}, nil
			})
			rec := httptest.NewRecorder()
			ctx := context.WithValue(context.Background(), http.ServerContextKey, &http.Server{})
			p.ServeHTTP(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/account/a/activity", nil))
			if rec.Code != tc.status || errorBody(t, rec) != tc.message || rec.Header().Get("Content-Length") != "" || p.cache.Size() != 0 {
				t.Fatalf("status %d, body %s, cache size %d", rec.Code, rec.Body, p.cache.Size())
			}
			waitFor(t, "circuit opening", b.Circuit.IsOpen)
			if tc.status == 504 && probe.calls.Load() != 1 {
				t.Fatal("deadline was not confirmed")
			}
		})
	}
}

func TestCachedResponseKeepsClientHeadersSeparate(t *testing.T) {
	p := NewProxy(true)
	if err := p.AddBackend("/test", "", "http://test", 1, 60, nil, CircuitSettings{Threshold: 1}); err != nil {
		t.Fatal(err)
	}
	p.routes[0].Backend.ReverseProxy.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{Request: r, StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("ok"))}, nil
	})
	for _, tc := range []struct{ id, encoding, cache string }{{"a", "gzip", "MISS"}, {"b", "gzip", "HIT"}, {"c", "", "MISS"}} {
		rec := httptest.NewRecorder()
		rec.Header().Set("X-Correlation-ID", tc.id)
		r := httptest.NewRequest(http.MethodGet, "/test", nil)
		r.Header.Set("Accept-Encoding", tc.encoding)
		p.ServeHTTP(rec, r)
		if got := rec.Header().Values("X-Correlation-ID"); len(got) != 1 || got[0] != tc.id || rec.Header().Get("X-Cache") != tc.cache || rec.Body.String() != "ok" {
			t.Fatalf("id %s headers: %v, body: %s", tc.id, rec.Header(), rec.Body)
		}
	}
}
