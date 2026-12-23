package corereader

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/greymass/roborovski/libraries/corestream"
)

func TestNewHTTPReaderTrimsTrailingSlash(t *testing.T) {
	var mu sync.Mutex
	var seen []string
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.Path+" "+string(body))
		mu.Unlock()
		switch r.URL.Path {
		case "/v1/history/get_state_binary":
			w.Write(corestream.EncodeGetStateResponse(&corestream.GetStateResponse{HEAD: 20, LIB: 10}))
		case "/v1/history/get_actions_by_globs_binary":
			w.Write(corestream.EncodeGetActionsByGlobsResponse(&corestream.GetActionsByGlobsResponse{}))
		default:
			http.NotFound(w, r)
		}
	})
	server := httptest.NewServer(mux)
	defer server.Close()

	for _, base := range []string{server.URL + "/", server.URL + "//"} {
		mu.Lock()
		seen = nil
		mu.Unlock()
		hr, err := NewHTTPReader(base, false)
		if err != nil {
			t.Fatal(err)
		}
		if _, lib, err := hr.GetStateProps(true); err != nil || lib != 10 {
			t.Errorf("%s: state lib=%d err=%v", base, lib, err)
		}
		hr.GetActionsByGlobalSeqs([]uint64{5})
		hr.Close()
		want := []string{
			"GET /v1/history/get_state_binary ",
			`POST /v1/history/get_actions_by_globs_binary {"global_seqs":[5]}`,
		}
		mu.Lock()
		if len(seen) != len(want) || seen[0] != want[0] || seen[1] != want[1] {
			t.Errorf("%s: requests = %q, want %q", base, seen, want)
		}
		mu.Unlock()
	}
}

func TestHTTPReaderReusesConnectionsUnderConcurrency(t *testing.T) {
	var newConns atomic.Int64
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(corestream.EncodeGetStateResponse(&corestream.GetStateResponse{HEAD: 20, LIB: 10}))
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	server.Start()
	defer server.Close()

	hr, err := NewHTTPReader(server.URL, false)
	if err != nil {
		t.Fatal(err)
	}
	defer hr.Close()

	const clients, rounds = 24, 20
	for round := 0; round < rounds; round++ {
		var wg sync.WaitGroup
		for c := 0; c < clients; c++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if _, _, err := hr.GetStateProps(true); err != nil {
					t.Error(err)
				}
			}()
		}
		wg.Wait()
	}
	if n := newConns.Load(); n > 2*clients {
		t.Errorf("opened %d connections for %d clients over %d rounds, want at most %d", n, clients, rounds, 2*clients)
	}
}
