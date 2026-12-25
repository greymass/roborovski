package main

import (
	"fmt"
	"net/http"

	"github.com/greymass/roborovski/services/apiproxy/internal/middleware"
	"github.com/greymass/roborovski/services/apiproxy/internal/proxy"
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

func newRateLimiter(cfg *Config, routes interface {
	Route(path string) (string, bool)
}) *middleware.RateLimiter {
	perRoute := make(map[string]*middleware.Buckets)
	for _, route := range cfg.Routes {
		if route.RateLimit > 0 {
			perRoute[proxy.RouteKey(route.Path, route.Suffix)] = middleware.NewBuckets(route.RateLimit)
		}
	}
	rl := middleware.NewRateLimiter(middleware.NewBuckets(cfg.GlobalRateLimit), func(r *http.Request) *middleware.Buckets {
		if key, ok := routes.Route(r.URL.Path); ok {
			return perRoute[key]
		}
		return nil
	})
	if exempt, err := middleware.ParseRateLimitExempt(cfg.RateLimitExempt); err == nil {
		rl.Exempt(exempt)
	}
	return rl
}
