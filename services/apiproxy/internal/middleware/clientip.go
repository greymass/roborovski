package middleware

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"

	"github.com/greymass/roborovski/libraries/server"
)

const CloudflareKeyword = "cloudflare"

var cloudflareRanges = []string{
	"173.245.48.0/20",
	"103.21.244.0/22",
	"103.22.200.0/22",
	"103.31.4.0/22",
	"141.101.64.0/18",
	"108.162.192.0/18",
	"190.93.240.0/20",
	"188.114.96.0/20",
	"197.234.240.0/22",
	"198.41.128.0/17",
	"162.158.0.0/15",
	"104.16.0.0/13",
	"104.24.0.0/14",
	"172.64.0.0/13",
	"131.0.72.0/22",
	"2400:cb00::/32",
	"2606:4700::/32",
	"2803:f800::/32",
	"2405:b500::/32",
	"2405:8100::/32",
	"2a06:98c0::/29",
	"2c0f:f248::/32",
}

const socketClient = "unix"

type clientKey struct{}

type client struct {
	addr netip.Addr
}

type ClientIPConfig struct {
	TrustedProxies     []string
	Header             string
	RequireTrustedPeer bool
}

type ClientIP struct {
	trusted        []netip.Prefix
	header         string
	forwardedFor   bool
	requireTrusted bool
}

func ParseTrustedProxies(entries []string) ([]netip.Prefix, error) {
	return parsePrefixes("trusted-proxies", entries)
}

func ParseRateLimitExempt(entries []string) ([]netip.Prefix, error) {
	return parsePrefixes("rate-limit-exempt", entries)
}

func parsePrefixes(option string, entries []string) ([]netip.Prefix, error) {
	var prefixes []netip.Prefix
	for _, entry := range entries {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if strings.EqualFold(entry, CloudflareKeyword) {
			for _, cidr := range cloudflareRanges {
				prefixes = append(prefixes, netip.MustParsePrefix(cidr))
			}
			continue
		}
		if strings.Contains(entry, "/") {
			prefix, err := netip.ParsePrefix(entry)
			if err != nil {
				return nil, fmt.Errorf("%s: %q is not an address, CIDR or %q", option, entry, CloudflareKeyword)
			}
			prefixes = append(prefixes, prefix.Masked())
			continue
		}
		addr, err := netip.ParseAddr(entry)
		if err != nil {
			return nil, fmt.Errorf("%s: %q is not an address, CIDR or %q", option, entry, CloudflareKeyword)
		}
		addr = addr.Unmap()
		prefixes = append(prefixes, netip.PrefixFrom(addr, addr.BitLen()))
	}
	return prefixes, nil
}

func clientAddr(r *http.Request) (netip.Addr, bool) {
	if c, ok := r.Context().Value(clientKey{}).(client); ok {
		return c.addr, c.addr.IsValid()
	}
	return peerAddr(r)
}

func NewClientIP(cfg ClientIPConfig) (*ClientIP, error) {
	trusted, err := ParseTrustedProxies(cfg.TrustedProxies)
	if err != nil {
		return nil, err
	}
	header := http.CanonicalHeaderKey(strings.TrimSpace(cfg.Header))
	if header == "" {
		header = "X-Forwarded-For"
	}
	return &ClientIP{
		trusted:        trusted,
		header:         header,
		forwardedFor:   header == "X-Forwarded-For",
		requireTrusted: cfg.RequireTrustedPeer,
	}, nil
}

func (c *ClientIP) isTrusted(addr netip.Addr) bool {
	for _, prefix := range c.trusted {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func fromSocket(r *http.Request) bool {
	_, ok := r.Context().Value(http.LocalAddrContextKey).(*net.UnixAddr)
	return ok
}

func peerAddr(r *http.Request) (netip.Addr, bool) {
	addrPort, err := netip.ParseAddrPort(r.RemoteAddr)
	if err == nil {
		return addrPort.Addr().Unmap(), true
	}
	addr, err := netip.ParseAddr(r.RemoteAddr)
	if err == nil {
		return addr.Unmap(), true
	}
	return netip.Addr{}, false
}

func parseHop(value string) (netip.Addr, bool) {
	value = strings.TrimSpace(value)
	if addr, err := netip.ParseAddr(value); err == nil {
		return addr.Unmap(), true
	}
	if addrPort, err := netip.ParseAddrPort(value); err == nil {
		return addrPort.Addr().Unmap(), true
	}
	return netip.Addr{}, false
}

func (c *ClientIP) fromHeader(r *http.Request, fallback netip.Addr) netip.Addr {
	values := r.Header.Values(c.header)
	if len(values) == 0 {
		return fallback
	}
	if !c.forwardedFor {
		if addr, ok := parseHop(strings.Split(values[0], ",")[0]); ok {
			return addr
		}
		return fallback
	}
	var hops []string
	for _, value := range values {
		hops = append(hops, strings.Split(value, ",")...)
	}
	nearest := fallback
	for i := len(hops) - 1; i >= 0; i-- {
		addr, ok := parseHop(hops[i])
		if !ok {
			return nearest
		}
		if !c.isTrusted(addr) {
			return addr
		}
		nearest = addr
	}
	return nearest
}

func (c *ClientIP) Resolve(r *http.Request) (netip.Addr, bool) {
	if fromSocket(r) {
		return c.fromHeader(r, netip.Addr{}), true
	}
	peer, ok := peerAddr(r)
	if !ok || !c.isTrusted(peer) {
		return peer, false
	}
	return c.fromHeader(r, peer), true
}

func (c *ClientIP) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		addr, trusted := c.Resolve(r)
		if c.requireTrusted && !trusted {
			server.WriteError(w, http.StatusForbidden, "request source not allowed")
			return
		}
		ctx := context.WithValue(r.Context(), clientKey{}, client{addr: addr})
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func GetRealIP(r *http.Request) string {
	if c, ok := r.Context().Value(clientKey{}).(client); ok {
		if !c.addr.IsValid() {
			return socketClient
		}
		return c.addr.String()
	}
	host, _, _ := net.SplitHostPort(r.RemoteAddr)
	return host
}

func ClientBucket(r *http.Request) string {
	c, ok := r.Context().Value(clientKey{}).(client)
	if !ok {
		return GetRealIP(r)
	}
	if !c.addr.IsValid() {
		return socketClient
	}
	if c.addr.Is6() {
		return netip.PrefixFrom(c.addr, 64).Masked().String()
	}
	return c.addr.String()
}
