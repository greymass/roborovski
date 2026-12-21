package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type fakeProbe struct {
	mu      sync.Mutex
	results []error
	calls   atomic.Int32
	block   chan struct{}
}

func (f *fakeProbe) probe(ctx context.Context) error {
	f.calls.Add(1)
	if f.block != nil {
		<-f.block
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.results) == 0 {
		return nil
	}
	err := f.results[0]
	if len(f.results) > 1 {
		f.results = f.results[1:]
	}
	return err
}

func newTestCircuit(threshold int, open time.Duration, p *fakeProbe) *Circuit {
	c := NewCircuit("test", CircuitSettings{Threshold: threshold, OpenDuration: open}, p.probe)
	c.probeGap = 5 * time.Millisecond
	return c
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestCircuitOpensAfterConsecutiveFailures(t *testing.T) {
	c := newTestCircuit(3, time.Hour, &fakeProbe{results: []error{errors.New("down")}})
	c.Record(OutcomeFailure)
	c.Record(OutcomeFailure)
	if c.IsOpen() {
		t.Fatal("opened before threshold")
	}
	c.Record(OutcomeFailure)
	if !c.IsOpen() {
		t.Fatal("did not open at threshold")
	}
	retry, ok := c.Allow()
	if ok || retry <= 0 {
		t.Fatalf("Allow() = %v, %v; want refused with time left", retry, ok)
	}
}

func TestCircuitSuccessResetsCount(t *testing.T) {
	c := newTestCircuit(3, time.Hour, &fakeProbe{})
	c.Record(OutcomeFailure)
	c.Record(OutcomeFailure)
	c.Record(OutcomeSuccess)
	c.Record(OutcomeFailure)
	c.Record(OutcomeFailure)
	if c.IsOpen() {
		t.Fatal("success did not reset the failure count")
	}
}

func TestCircuitIgnoredNeitherCountsNorResets(t *testing.T) {
	c := newTestCircuit(2, time.Hour, &fakeProbe{})
	c.Record(OutcomeFailure)
	c.Record(OutcomeIgnored)
	c.Record(OutcomeFailure)
	if !c.IsOpen() {
		t.Fatal("ignored outcome reset the count")
	}
}

func TestCircuitSuspectCountsOnlyWhenProbeFails(t *testing.T) {
	healthy := &fakeProbe{}
	c := newTestCircuit(2, time.Hour, healthy)
	for range 10 {
		c.Record(OutcomeSuspect)
	}
	if c.IsOpen() {
		t.Fatal("suspect failures with a healthy probe opened the circuit")
	}

	down := &fakeProbe{results: []error{errors.New("down")}}
	c = newTestCircuit(2, time.Hour, down)
	c.Record(OutcomeSuspect)
	c.Record(OutcomeSuspect)
	if !c.IsOpen() {
		t.Fatal("confirmed suspect failures did not open the circuit")
	}
}

func TestCircuitConcurrentSuspectsShareOneProbe(t *testing.T) {
	p := &fakeProbe{results: []error{errors.New("down")}, block: make(chan struct{})}
	c := newTestCircuit(100, time.Hour, p)
	var wg sync.WaitGroup
	for range 5 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.Confirm()
		}()
	}
	waitFor(t, "first probe", func() bool { return p.calls.Load() == 1 })
	time.Sleep(20 * time.Millisecond)
	close(p.block)
	wg.Wait()
	if got := p.calls.Load(); got != 1 {
		t.Fatalf("probe ran %d times, want 1", got)
	}
}

func TestCircuitClosesAfterTwoGoodProbes(t *testing.T) {
	p := &fakeProbe{results: []error{errors.New("down"), nil}}
	c := newTestCircuit(1, 30*time.Millisecond, p)
	c.Record(OutcomeFailure)
	if !c.IsOpen() {
		t.Fatal("circuit did not open")
	}
	waitFor(t, "close", func() bool { return !c.IsOpen() })
	if got := p.calls.Load(); got != 3 {
		t.Fatalf("probe ran %d times, want 3 (one failed, two good)", got)
	}
}

func TestCircuitFailedProbeRestartsOpenPeriod(t *testing.T) {
	p := &fakeProbe{results: []error{errors.New("down"), nil}}
	open := 40 * time.Millisecond
	c := newTestCircuit(1, open, p)
	start := time.Now()
	c.Record(OutcomeFailure)
	waitFor(t, "close", func() bool { return !c.IsOpen() })
	if elapsed := time.Since(start); elapsed < 2*open {
		t.Fatalf("closed after %s, want at least two open periods (%s)", elapsed, 2*open)
	}
}

func TestClassifyError(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	bg := context.Background()
	cases := []struct {
		name string
		ctx  context.Context
		err  error
		want Outcome
	}{
		{"client hung up", canceled, context.Canceled, OutcomeIgnored},
		{"deadline", bg, context.DeadlineExceeded, OutcomeSuspect},
		{"refused", bg, &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, OutcomeFailure},
		{"reset", bg, &net.OpError{Op: "read", Err: syscall.ECONNRESET}, OutcomeFailure},
		{"missing socket", bg, &net.OpError{Op: "dial", Err: syscall.ENOENT}, OutcomeFailure},
		{"eof", bg, io.EOF, OutcomeFailure},
		{"unknown", bg, errors.New("something else"), OutcomeSuspect},
	}
	for _, tc := range cases {
		if got := classifyError(tc.ctx, tc.err); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestClassifyStatus(t *testing.T) {
	for _, code := range []int{502, 503, 504} {
		if classifyStatus(code) != OutcomeSuspect {
			t.Errorf("%d should be suspect", code)
		}
	}
	for _, code := range []int{200, 400, 404, 429, 500} {
		if classifyStatus(code) != OutcomeSuccess {
			t.Errorf("%d should be success", code)
		}
	}
}

func closedAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	return "http://" + addr
}

func TestProxyOpensOnRefusedBackendAndAnswersJSON503(t *testing.T) {
	p := NewProxy(false)
	if err := p.AddBackend("/account", "", closedAddress(t), 5, 0, nil, CircuitSettings{Threshold: 3, OpenDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/account/a/activity", nil))
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("request %d: status %d, want 502", i, rec.Code)
		}
	}
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/account/a/activity", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", rec.Code)
	}
	secs, err := strconv.Atoi(rec.Header().Get("Retry-After"))
	if err != nil || secs < 3599 || secs > 3600 {
		t.Fatalf("Retry-After = %q, want about 3600", rec.Header().Get("Retry-After"))
	}
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body["error"] != "backend unavailable" {
		t.Fatalf("body = %q", rec.Body.String())
	}
}

func TestProxyRoutesShareOneCircuitPerBackend(t *testing.T) {
	p := NewProxy(false)
	backend := closedAddress(t)
	settings := CircuitSettings{Threshold: 2, OpenDuration: time.Hour}
	if err := p.AddBackend("/account", "", backend, 5, 0, nil, settings); err != nil {
		t.Fatal(err)
	}
	if err := p.AddBackend("/v1/history", "", backend, 5, 0, nil, settings); err != nil {
		t.Fatal(err)
	}
	if p.routes[0].Backend.Circuit != p.routes[1].Backend.Circuit {
		t.Fatal("routes to the same backend have separate circuits")
	}
	for _, path := range []string{"/account/a/activity", "/v1/history/get_actions"} {
		p.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/account/a/activity", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503 from the shared open circuit", rec.Code)
	}
}

func TestProxyUnconfirmedGatewayErrorsKeepCircuitClosed(t *testing.T) {
	var healthCalls atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			healthCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer backend.Close()

	p := NewProxy(false)
	if err := p.AddBackend("/account", "", backend.URL, 5, 0, nil, CircuitSettings{Threshold: 2, OpenDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	for range 5 {
		rec := httptest.NewRecorder()
		p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/account/a/activity", nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status %d, want the backend's 503 passed through", rec.Code)
		}
		waitFor(t, "probe", func() bool { return healthCalls.Load() > 0 })
	}
	if p.routes[0].Backend.Circuit.IsOpen() {
		t.Fatal("a healthy probe should keep the circuit closed")
	}
}

func TestProxyConfirmedGatewayErrorsOpenCircuit(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer backend.Close()

	p := NewProxy(false)
	if err := p.AddBackend("/account", "", backend.URL, 5, 0, nil, CircuitSettings{Threshold: 2, OpenDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	circuit := p.routes[0].Backend.Circuit
	for i := 0; i < 10 && !circuit.IsOpen(); i++ {
		p.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/account/a/activity", nil))
		time.Sleep(10 * time.Millisecond)
	}
	waitFor(t, fmt.Sprintf("circuit for %s to open", backend.URL), circuit.IsOpen)
}

func TestProxyClientHangupDoesNotCount(t *testing.T) {
	release := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer backend.Close()
	defer close(release)

	p := NewProxy(false)
	if err := p.AddBackend("/account", "", backend.URL, 5, 0, nil, CircuitSettings{Threshold: 1, OpenDuration: time.Hour}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/account/a/activity", nil).WithContext(ctx)
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	p.ServeHTTP(httptest.NewRecorder(), req)
	time.Sleep(20 * time.Millisecond)
	if p.routes[0].Backend.Circuit.IsOpen() {
		t.Fatal("a client hanging up opened the circuit")
	}
}

func TestSuccessClearsPendingFailures(t *testing.T) {
	probe := &fakeProbe{results: []error{errors.New("down")}, block: make(chan struct{})}
	c := newTestCircuit(2, time.Hour, probe)
	c.confirm(true)
	waitFor(t, "first probe", func() bool { return probe.calls.Load() == 1 })
	c.Record(OutcomeSuccess)
	c.confirm(true)
	close(probe.block)
	waitFor(t, "confirmation", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return !c.confirming
	})
	if c.IsOpen() {
		t.Fatal("counted a failure from before the success")
	}
	c.Record(OutcomeFailure)
	if !c.IsOpen() {
		t.Fatal("lost the failure after the success")
	}
}

func TestHealthProbeRequiresCompleteResponse(t *testing.T) {
	client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(errorReader{io.ErrUnexpectedEOF})}, nil
	})}
	if err := healthProbe(client, "http://backend")(context.Background()); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated health response: %v", err)
	}
}

func TestHealthProbeTakesAnyAnswerBelow500(t *testing.T) {
	for _, tc := range []struct {
		status  int
		healthy bool
	}{
		{http.StatusOK, true},
		{http.StatusNotFound, true},
		{http.StatusMethodNotAllowed, true},
		{http.StatusInternalServerError, false},
		{http.StatusBadGateway, false},
		{http.StatusServiceUnavailable, false},
	} {
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(""))}, nil
		})}
		err := healthProbe(client, "http://backend")(context.Background())
		if (err == nil) != tc.healthy {
			t.Errorf("status %d: err = %v, want healthy %v", tc.status, err, tc.healthy)
		}
	}
}

func TestProxyCircuitClosesForBackendWithoutHealth(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			conn, _, err := w.(http.Hijacker).Hijack()
			if err == nil {
				conn.Close()
			}
			return
		}
		if r.URL.Path == "/health" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer backend.Close()

	p := NewProxy(false)
	if err := p.AddBackend("/v1/shipload", "", backend.URL, 5, 0, nil, CircuitSettings{Threshold: 2, OpenDuration: 20 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	circuit := p.routes[0].Backend.Circuit
	circuit.probeGap = 5 * time.Millisecond
	for range 2 {
		p.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/shipload/state", nil))
	}
	if !circuit.IsOpen() {
		t.Fatal("dropped connections did not open the circuit")
	}
	down.Store(false)
	waitFor(t, "circuit to close", func() bool { return !circuit.IsOpen() })
	rec := httptest.NewRecorder()
	p.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/shipload/state", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, want 200 once the backend is back", rec.Code)
	}
}

type errorReader struct{ err error }

func (r errorReader) Read([]byte) (int, error) { return 0, r.err }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }
