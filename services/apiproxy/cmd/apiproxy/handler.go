package main

import (
	"fmt"
	"net/http"

	"github.com/greymass/roborovski/services/apiproxy/internal/middleware"
)

func newProxyMux(proxy http.Handler, limit int) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "OK\n")
	})
	limited := middleware.ConcurrencyMiddleware(limit, proxy)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" {
			http.Redirect(w, r, "/docs", http.StatusFound)
			return
		}
		limited.ServeHTTP(w, r)
	})
	return mux
}
