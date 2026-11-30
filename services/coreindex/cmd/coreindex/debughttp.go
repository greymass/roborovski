package main

import (
	"net/http"
	"net/http/pprof"

	"github.com/greymass/roborovski/libraries/logger"
)

func rpcMux(handle http.HandlerFunc) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/", handle)
	return mux
}

func pprofMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

func startPprof(port string) {
	if port == "" || port == "none" {
		return
	}
	addr := "localhost:" + port
	mux := pprofMux()
	go func() {
		if err := http.ListenAndServe(addr, mux); err != nil {
			logger.Printf("http", "pprof server on %s: %v", addr, err)
		}
	}()
	logger.Printf("http", "pprof listening on %s", addr)
}
