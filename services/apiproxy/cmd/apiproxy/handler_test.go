package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestProxyConcurrencyLimit(t *testing.T) {
	for _, limit := range []int{1, 3} {
		t.Run(fmt.Sprint(limit), func(t *testing.T) {
			entered := make(chan struct{}, limit+1)
			release := make(chan struct{})
			done := make(chan int, limit+1)
			defer close(release)
			proxy := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				entered <- struct{}{}
				<-release
				w.WriteHeader(http.StatusOK)
			})
			handler := newProxyMux(proxy, limit)
			start := func(path string) {
				go func() {
					rec := httptest.NewRecorder()
					handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
					done <- rec.Code
				}()
			}
			awaitEntry := func() {
				t.Helper()
				select {
				case <-entered:
				case <-time.After(time.Second):
					t.Fatal("request did not enter proxy")
				}
			}
			for i := 0; i < limit; i++ {
				start(fmt.Sprintf("/route/%d", i))
				awaitEntry()
			}
			for _, path := range []string{"/health", "/"} {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
				if rec.Code != http.StatusOK && rec.Code != http.StatusFound {
					t.Fatalf("%s: status %d", path, rec.Code)
				}
			}
			busy := make(chan *httptest.ResponseRecorder, 1)
			go func() {
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/another-route", nil))
				busy <- rec
			}()
			select {
			case rec := <-busy:
				if rec.Code != http.StatusServiceUnavailable {
					t.Fatalf("status %d, want 503", rec.Code)
				}
				if got := rec.Header().Get("Retry-After"); got != "1" {
					t.Errorf("Retry-After = %q", got)
				}
				if got := rec.Header().Get("Content-Type"); got != "application/json; charset=utf-8" {
					t.Errorf("Content-Type = %q", got)
				}
				var body map[string]string
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				if len(body) != 1 || body["error"] != "server busy" {
					t.Errorf("body = %v", body)
				}
			case <-time.After(time.Second):
				t.Fatal("over-cap request waited")
			}
			release <- struct{}{}
			if code := <-done; code != http.StatusOK {
				t.Fatalf("status %d, want 200", code)
			}
			start("/replacement")
			awaitEntry()
			for i := 0; i < limit; i++ {
				release <- struct{}{}
				if code := <-done; code != http.StatusOK {
					t.Fatalf("status %d, want 200", code)
				}
			}
		})
	}
}

func TestProxyConcurrencyLimitReleasesAfterPanic(t *testing.T) {
	calls := 0
	handler := newProxyMux(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			panic("handler failure")
		}
		w.WriteHeader(http.StatusOK)
	}), 1)
	func() {
		defer func() {
			if recover() == nil {
				t.Error("expected handler panic")
			}
		}()
		handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/test", nil))
	}()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/test", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("slot was not released: status %d", rec.Code)
	}
}
