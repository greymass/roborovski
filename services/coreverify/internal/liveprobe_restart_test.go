package internal

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func runFakeProbe(t *testing.T, f *fakeChain, cfg ProbeConfig, drive func()) *ProbeReport {
	t.Helper()
	srv := httptest.NewServer(f.handler())
	defer srv.Close()
	cfg.WriterURL, cfg.CoreindexURL = srv.URL, srv.URL
	cfg.PollInterval = 10 * time.Millisecond
	cfg.LateAfter = 200 * time.Millisecond
	cfg.MissingAfter = 2 * time.Second
	cfg.BehindAfter = 5 * time.Second
	if cfg.RestartGrace == 0 {
		cfg.RestartGrace = time.Minute
	}
	probe := NewLiveProbe(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan *ProbeReport)
	go func() {
		r, err := probe.Run(ctx)
		if err != nil {
			t.Error(err)
		}
		done <- r
	}()
	time.Sleep(50 * time.Millisecond)
	drive()
	time.Sleep(100 * time.Millisecond)
	cancel()
	return <-done
}

func (f *fakeChain) step(n uint32) {
	f.commit(n, time.Now().UnixMicro())
	f.serve(n)
}

func (f *fakeChain) set(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

// Polls run one at a time, so the second answer counted here comes from a request sent after the call.
func (f *fakeChain) awaitInfoPolls(t *testing.T, n int) {
	t.Helper()
	f.mu.Lock()
	want := f.infoServed + n
	f.mu.Unlock()
	deadline := time.Now().Add(10 * time.Second)
	for {
		f.mu.Lock()
		got := f.infoServed
		f.mu.Unlock()
		if got >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("coreindex answered %d of %d get_info polls", got-want+n, n)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestLiveProbeTransientErrorStaysSteady(t *testing.T) {
	f := &fakeChain{withhold: map[uint32]bool{}, startedUs: 1}
	f.step(100)
	r := runFakeProbe(t, f, ProbeConfig{MinObservations: 1}, func() {
		for n := uint32(101); n <= 105; n++ {
			if n == 103 {
				f.set(func() { f.infoFails = 30 })
			}
			f.step(n)
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(400 * time.Millisecond)
	})
	if len(r.Restarts) != 0 {
		t.Fatalf("restarts %v from a transient error", r.Restarts)
	}
	if _, ok := r.Paths[PathHTTP].Classes[ClassAfterRestart]; ok {
		t.Fatal("blocks classed after_restart without a restart")
	}
	s := r.Paths[PathHTTP].Classes[ClassSteady]
	if s == nil || s.Count != 5 {
		t.Fatalf("steady stats %+v", s)
	}
	var late int
	for _, rec := range r.Paths[PathHTTP].Late {
		if rec.Class == ClassSteady && rec.Status == StatusLate {
			late++
		}
	}
	if late == 0 || r.Status != "failed" || r.Paths[PathHTTP].Status != PathFailed {
		t.Fatalf("late steady blocks %d, path %s, run %s; want late blocks to fail the run", late, r.Paths[PathHTTP].Status, r.Status)
	}
}

func TestLiveProbeCoreindexRestartWindow(t *testing.T) {
	f := &fakeChain{withhold: map[uint32]bool{}, startedUs: 1}
	f.step(100)
	r := runFakeProbe(t, f, ProbeConfig{MinObservations: 1}, func() {
		f.step(101)
		f.awaitInfoPolls(t, 2)
		f.set(func() { f.infoFails = 30; f.startedUs = 2 })
		f.step(102)
		f.awaitInfoPolls(t, 2)
		f.step(103)
		f.awaitInfoPolls(t, 2)
	})
	if len(r.Restarts) != 1 || !strings.HasPrefix(r.Restarts[0], "coreindex:") || !strings.Contains(r.Restarts[0], "started_at_us changed from 1 to 2") {
		t.Fatalf("restarts %v, want one coreindex restart", r.Restarts)
	}
	http := r.Paths[PathHTTP]
	if s := http.Classes[ClassSteady]; s == nil || s.Count != 1 {
		t.Fatalf("steady http %+v, want block 101 only", s)
	}
	if s := http.Classes[ClassAfterRestart]; s == nil || s.Count != 2 {
		t.Fatalf("after_restart http %+v, want blocks 102 and 103", s)
	}
	if r.Status != "passed" {
		t.Fatalf("status %s failures %v", r.Status, r.Failures)
	}
}

func TestLiveProbeWriterRingShrinkIsARestart(t *testing.T) {
	f := &fakeChain{withhold: map[uint32]bool{}, startedUs: 1}
	f.step(100)
	r := runFakeProbe(t, f, ProbeConfig{MinObservations: 1}, func() {
		f.step(101)
		time.Sleep(50 * time.Millisecond)
		f.set(func() { f.rows = nil })
		time.Sleep(50 * time.Millisecond)
		f.step(102)
		time.Sleep(50 * time.Millisecond)
	})
	if len(r.Restarts) != 1 || !strings.Contains(r.Restarts[0], "writer:") || !strings.Contains(r.Restarts[0], "ring shrank from 2 to 0") {
		t.Fatalf("restarts %v, want one writer restart", r.Restarts)
	}
	if s := r.Paths[PathHTTP].Classes[ClassAfterRestart]; s == nil || s.Count != 1 {
		t.Fatalf("after_restart http %+v, want block 102", s)
	}
}

func TestLiveProbeTooFewObservationsIsInconclusive(t *testing.T) {
	f := &fakeChain{withhold: map[uint32]bool{}, startedUs: 1}
	f.step(100)
	r := runFakeProbe(t, f, ProbeConfig{}, func() {
		for n := uint32(101); n <= 103; n++ {
			f.step(n)
			time.Sleep(20 * time.Millisecond)
		}
	})
	if r.Status != "inconclusive" || r.Paths[PathHTTP].Status != PathInsufficient || r.Paths[PathHTTP].Eligible != 3 {
		t.Fatalf("status %s, http %s with %d eligible; want inconclusive, insufficient, 3", r.Status, r.Paths[PathHTTP].Status, r.Paths[PathHTTP].Eligible)
	}
}
