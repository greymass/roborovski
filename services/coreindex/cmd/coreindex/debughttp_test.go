package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestRPCMuxDoesNotServePprof(t *testing.T) {
	var hits int
	mux := rpcMux(func(w http.ResponseWriter, r *http.Request) {
		hits++
		w.WriteHeader(http.StatusTeapot)
	})
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/profile?seconds=1", "/v1/get_info"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusTeapot {
			t.Fatalf("%s: status %d, want the RPC handler", path, rec.Code)
		}
	}
	if hits != 4 {
		t.Fatalf("RPC handler saw %d requests, want 4", hits)
	}
}

func TestPprofMuxServesIndex(t *testing.T) {
	rec := httptest.NewRecorder()
	pprofMux().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/heap?debug=1", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("heap profile: status %d", rec.Code)
	}
}
