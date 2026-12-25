package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/greymass/roborovski/services/apiproxy/internal/middleware"
	"github.com/greymass/roborovski/services/apiproxy/internal/proxy"
)

const routesINI = `
[route]
path = /v1/history
backend = http://127.0.0.1:1
rate-limit = 1

[route]
path = /account
backend = http://127.0.0.1:1
`

func writeConfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.ini")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestClientIPConfig(t *testing.T) {
	cfg, err := loadConfig(writeConfig(t, "trusted-proxies = 10.0.0.0/8, cloudflare\n"+routesINI))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.TrustedProxies) != 2 || cfg.ClientIPHeader != "X-Forwarded-For" {
		t.Fatalf("trusted %v header %q", cfg.TrustedProxies, cfg.ClientIPHeader)
	}
	if cfg.Routes[0].RateLimit != 1 || cfg.Routes[1].RateLimit != 0 {
		t.Fatalf("route limits %d %d, want 1 and unset", cfg.Routes[0].RateLimit, cfg.Routes[1].RateLimit)
	}

	for name, body := range map[string]string{
		"bad cidr":          "trusted-proxies = 10.0.0.0/40\n",
		"require with none": "require-trusted-proxy = true\n",
		"negative rate":     "[route]\npath = /x\nbackend = http://127.0.0.1:1\nrate-limit = -1\n",
		"bad exempt":        "rate-limit-exempt = not-an-address\n",
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := loadConfig(writeConfig(t, body+routesINI)); err == nil {
				t.Fatal("accepted")
			}
		})
	}
}

func TestRouteRateLimitBehindTrustedProxy(t *testing.T) {
	cfg, err := loadConfig(writeConfig(t, "trusted-proxies = 10.0.0.0/8\nglobal-rate-limit = 100\n"+routesINI))
	if err != nil {
		t.Fatal(err)
	}
	p := proxy.NewProxy(false)
	for _, r := range cfg.Routes {
		if err := p.AddBackend(r.Path, r.Suffix, r.Backend, r.Timeout, 0, nil, proxy.CircuitSettings{Threshold: 1, OpenDuration: 1}); err != nil {
			t.Fatal(err)
		}
	}
	clientIP, err := middleware.NewClientIP(middleware.ClientIPConfig{TrustedProxies: cfg.TrustedProxies, Header: cfg.ClientIPHeader})
	if err != nil {
		t.Fatal(err)
	}
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})
	h := clientIP.Middleware(newRateLimiter(cfg, p).Middleware(ok))

	send := func(path, peer, forwarded string) int {
		r := httptest.NewRequest(http.MethodGet, path, nil)
		r.RemoteAddr = peer
		if forwarded != "" {
			r.Header.Set("X-Forwarded-For", forwarded)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		return rec.Code
	}

	for i := 0; i < 2; i++ {
		if code := send("/v1/history/get_actions", "10.0.0.1:1", "198.51.100.1"); code != http.StatusOK {
			t.Fatalf("request %d: %d", i, code)
		}
	}
	if code := send("/v1/history/get_actions", "10.0.0.1:1", "198.51.100.1"); code != http.StatusTooManyRequests {
		t.Fatalf("route cap: %d", code)
	}
	if code := send("/v1/history/get_actions", "10.0.0.1:1", "198.51.100.2"); code != http.StatusOK {
		t.Fatalf("second client behind the same proxy: %d", code)
	}
	if code := send("/account/x/activity", "10.0.0.1:1", "198.51.100.1"); code != http.StatusOK {
		t.Fatalf("uncapped route: %d", code)
	}
	if code := send("/v1/history/get_actions", "203.0.113.9:1", "198.51.100.3"); code != http.StatusOK {
		t.Fatalf("untrusted peer first request: %d", code)
	}
	send("/v1/history/get_actions", "203.0.113.9:1", "198.51.100.4")
	if code := send("/v1/history/get_actions", "203.0.113.9:1", "198.51.100.5"); code != http.StatusTooManyRequests {
		t.Fatalf("spoofed header picked a fresh bucket: %d", code)
	}
}

func TestRateLimitExemptMatchesResolvedClient(t *testing.T) {
	cfg, err := loadConfig(writeConfig(t, "trusted-proxies = 10.0.0.101\nclient-ip-header = CF-Connecting-IP\nrate-limit-exempt = 10.0.0.101\n"+routesINI))
	if err != nil {
		t.Fatal(err)
	}
	p := proxy.NewProxy(false)
	for _, r := range cfg.Routes {
		if err := p.AddBackend(r.Path, r.Suffix, r.Backend, r.Timeout, 0, nil, proxy.CircuitSettings{Threshold: 1, OpenDuration: 1}); err != nil {
			t.Fatal(err)
		}
	}
	clientIP, err := middleware.NewClientIP(middleware.ClientIPConfig{TrustedProxies: cfg.TrustedProxies, Header: cfg.ClientIPHeader})
	if err != nil {
		t.Fatal(err)
	}
	ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})
	h := clientIP.Middleware(newRateLimiter(cfg, p).Middleware(ok))

	send := func(visitor string) int {
		r := httptest.NewRequest(http.MethodGet, "/v1/history/get_actions", nil)
		r.RemoteAddr = "10.0.0.101:1"
		if visitor != "" {
			r.Header.Set("CF-Connecting-IP", visitor)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		return rec.Code
	}

	for i := 0; i < 20; i++ {
		if code := send(""); code != http.StatusOK {
			t.Fatalf("exempt proxy's own request %d: %d", i, code)
		}
	}
	for i := 0; i < 2; i++ {
		if code := send("198.51.100.1"); code != http.StatusOK {
			t.Fatalf("visitor request %d: %d", i, code)
		}
	}
	if code := send("198.51.100.1"); code != http.StatusTooManyRequests {
		t.Fatalf("visitor behind the exempt proxy was not limited: %d", code)
	}
}
