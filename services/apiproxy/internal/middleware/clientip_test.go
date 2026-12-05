package middleware

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
)

type seen struct {
	ip, bucket string
	called     bool
}

func run(t *testing.T, cfg ClientIPConfig, r *http.Request) (*httptest.ResponseRecorder, seen) {
	t.Helper()
	c, err := NewClientIP(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var s seen
	rec := httptest.NewRecorder()
	c.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s = seen{ip: GetRealIP(r), bucket: ClientBucket(r), called: true}
	})).ServeHTTP(rec, r)
	return rec, s
}

func request(peer string, headers map[string][]string) *http.Request {
	r := httptest.NewRequest(http.MethodGet, "/v1/x", nil)
	r.RemoteAddr = peer
	for k, vs := range headers {
		for _, v := range vs {
			r.Header.Add(k, v)
		}
	}
	return r
}

func socketRequest(headers map[string][]string) *http.Request {
	r := request("", headers)
	return r.WithContext(context.WithValue(r.Context(), http.LocalAddrContextKey, &net.UnixAddr{Name: "apiproxy.sock", Net: "unix"}))
}

func TestClientIP(t *testing.T) {
	xff := func(v ...string) map[string][]string { return map[string][]string{"X-Forwarded-For": v} }
	proxies := []string{"10.0.0.0/8", "192.0.2.7"}
	cases := []struct {
		name    string
		cfg     ClientIPConfig
		req     *http.Request
		ip      string
		bucket  string
		blocked bool
	}{
		{"no trusted proxies keys on peer", ClientIPConfig{}, request("203.0.113.5:4000", xff("198.51.100.1")), "203.0.113.5", "203.0.113.5", false},
		{"spoofed header from untrusted peer", ClientIPConfig{TrustedProxies: proxies}, request("203.0.113.5:4000", xff("198.51.100.1")), "203.0.113.5", "203.0.113.5", false},
		{"client behind trusted proxy", ClientIPConfig{TrustedProxies: proxies}, request("10.1.2.3:4000", xff("198.51.100.1")), "198.51.100.1", "198.51.100.1", false},
		{"rightmost untrusted hop wins", ClientIPConfig{TrustedProxies: proxies}, request("10.1.2.3:4000", xff("6.6.6.6, 198.51.100.1, 10.9.9.9", "192.0.2.7")), "198.51.100.1", "198.51.100.1", false},
		{"hop with port", ClientIPConfig{TrustedProxies: proxies}, request("10.1.2.3:4000", xff("198.51.100.1:5555")), "198.51.100.1", "198.51.100.1", false},
		{"all hops trusted takes leftmost", ClientIPConfig{TrustedProxies: proxies}, request("10.1.2.3:4000", xff("10.0.0.9, 10.0.0.8")), "10.0.0.9", "10.0.0.9", false},
		{"garbage hop stops at nearest trusted", ClientIPConfig{TrustedProxies: proxies}, request("10.1.2.3:4000", xff("junk, 10.0.0.8")), "10.0.0.8", "10.0.0.8", false},
		{"trusted peer without header", ClientIPConfig{TrustedProxies: proxies}, request("10.1.2.3:4000", nil), "10.1.2.3", "10.1.2.3", false},
		{"single-value header", ClientIPConfig{TrustedProxies: proxies, Header: "cf-connecting-ip"}, request("10.1.2.3:4000", map[string][]string{"Cf-Connecting-Ip": {"198.51.100.1"}, "X-Forwarded-For": {"6.6.6.6"}}), "198.51.100.1", "198.51.100.1", false},
		{"cloudflare keyword", ClientIPConfig{TrustedProxies: []string{"cloudflare"}, Header: "CF-Connecting-IP"}, request("173.245.48.1:443", map[string][]string{"CF-Connecting-IP": {"198.51.100.1"}}), "198.51.100.1", "198.51.100.1", false},
		{"cloudflare ipv6 range", ClientIPConfig{TrustedProxies: []string{"cloudflare"}, Header: "CF-Connecting-IP"}, request("[2606:4700::1]:443", map[string][]string{"CF-Connecting-IP": {"198.51.100.1"}}), "198.51.100.1", "198.51.100.1", false},
		{"socket peer is trusted", ClientIPConfig{}, socketRequest(xff("198.51.100.1")), "198.51.100.1", "198.51.100.1", false},
		{"socket peer without header", ClientIPConfig{}, socketRequest(nil), "unix", "unix", false},
		{"ipv6 buckets by /64", ClientIPConfig{}, request("[2001:db8:1:2:aaaa::1]:4000", nil), "2001:db8:1:2:aaaa::1", "2001:db8:1:2::/64", false},
		{"ipv4-mapped peer", ClientIPConfig{TrustedProxies: proxies}, request("[::ffff:10.1.2.3]:4000", xff("198.51.100.1")), "198.51.100.1", "198.51.100.1", false},
		{"require trusted blocks untrusted peer", ClientIPConfig{TrustedProxies: proxies, RequireTrustedPeer: true}, request("203.0.113.5:4000", nil), "", "", true},
		{"require trusted passes trusted peer", ClientIPConfig{TrustedProxies: proxies, RequireTrustedPeer: true}, request("10.1.2.3:4000", xff("198.51.100.1")), "198.51.100.1", "198.51.100.1", false},
		{"require trusted passes socket peer", ClientIPConfig{TrustedProxies: proxies, RequireTrustedPeer: true}, socketRequest(nil), "unix", "unix", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec, s := run(t, tc.cfg, tc.req)
			if tc.blocked {
				if s.called || rec.Code != http.StatusForbidden {
					t.Fatalf("status %d called %v, want 403", rec.Code, s.called)
				}
				return
			}
			if !s.called {
				t.Fatalf("status %d, handler not called", rec.Code)
			}
			if s.ip != tc.ip || s.bucket != tc.bucket {
				t.Fatalf("ip %q bucket %q, want %q %q", s.ip, s.bucket, tc.ip, tc.bucket)
			}
		})
	}
}

func TestParseTrustedProxies(t *testing.T) {
	if _, err := ParseTrustedProxies([]string{"10.0.0.0/8", "::1", " cloudflare "}); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"10.0.0.0/33", "example.com", "1.2.3"} {
		if _, err := ParseTrustedProxies([]string{bad}); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}
