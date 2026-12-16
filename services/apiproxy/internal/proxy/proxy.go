package proxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/greymass/roborovski/libraries/logger"
	"github.com/greymass/roborovski/libraries/server"
	"github.com/greymass/roborovski/services/apiproxy/internal/metrics"
)

type route struct {
	Path    string
	Suffix  string
	Backend *Backend
}

type Backend struct {
	Name          string
	Timeout       time.Duration
	URL           *url.URL
	ReverseProxy  *httputil.ReverseProxy
	Circuit       *Circuit
	Transport     *http.Transport
	CacheDuration time.Duration
	Validator     *RouteValidator
}

type exchangeKey struct{}

type exchange struct {
	backend  *Backend
	started  time.Time
	cacheKey string
	cache    *Cache
	done     bool
}

func (ex *exchange) finish(status int, outcome Outcome) {
	if ex.done {
		return
	}
	ex.done = true
	code := strconv.Itoa(status)
	metrics.BackendRequestsTotal.WithLabelValues(ex.backend.Name, code).Inc()
	metrics.BackendDuration.WithLabelValues(ex.backend.Name, code).Observe(time.Since(ex.started).Seconds())
	if outcome == OutcomeSuspect {
		ex.backend.Circuit.confirm(true)
	} else {
		ex.backend.Circuit.Record(outcome)
	}
}

type Proxy struct {
	routes   []route
	circuits map[string]*Circuit
	cache    *Cache
}

func NewProxy(cacheEnabled bool) *Proxy {
	return &Proxy{
		circuits: make(map[string]*Circuit),
		cache:    NewCache(cacheEnabled),
	}
}

func (p *Proxy) AddBackend(path, suffix, backend string, timeout int, cacheDuration int, validatorCfg *ValidatorConfig, circuitSettings CircuitSettings) error {
	parsedURL, err := url.Parse(backend)
	if err != nil {
		return fmt.Errorf("invalid backend URL %s: %w", backend, err)
	}

	dialer := &net.Dialer{Timeout: time.Duration(timeout) * time.Second}
	transport := &http.Transport{
		DialContext:           dialer.DialContext,
		TLSHandshakeTimeout:   dialer.Timeout,
		MaxIdleConns:          100,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	if parsedURL.Scheme == "unix" {
		transport.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", parsedURL.Path)
		}
	}

	reverseProxy := &httputil.ReverseProxy{
		Director: func(req *http.Request) {
			if parsedURL.Scheme == "unix" {
				req.URL.Scheme = "http"
				req.URL.Host = "unix"
			} else {
				req.URL.Scheme = parsedURL.Scheme
				req.URL.Host = parsedURL.Host
			}
			req.Host = req.URL.Host
		},
		Transport: transport,
		ModifyResponse: func(resp *http.Response) error {
			ex := resp.Request.Context().Value(exchangeKey{}).(*exchange)
			if resp.StatusCode == http.StatusSwitchingProtocols {
				ex.finish(resp.StatusCode, OutcomeSuccess)
				return nil
			}
			// Keep the status writable until the last backend byte arrives.
			data, err := io.ReadAll(resp.Body)
			if err != nil {
				return err
			}
			resp.Body.Close()
			resp.Body = io.NopCloser(bytes.NewReader(data))
			ex.finish(resp.StatusCode, classifyStatus(resp.StatusCode))
			if ex.cacheKey != "" && resp.StatusCode >= 200 && resp.StatusCode < 300 {
				headers := resp.Header.Clone()
				headers.Del("X-Correlation-ID")
				ex.cache.Set(ex.cacheKey, &CachedResponse{
					StatusCode: resp.StatusCode, Headers: headers, Body: data,
					ExpiresAt: time.Now().Add(ex.backend.CacheDuration),
				})
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			status, message := http.StatusBadGateway, "bad gateway"
			if isDeadline(r.Context(), err) {
				status, message = http.StatusGatewayTimeout, "backend timeout"
			}
			if ex, ok := r.Context().Value(exchangeKey{}).(*exchange); ok {
				ex.finish(status, classifyError(r.Context(), err))
			}
			logger.Printf("proxy", "Proxy error for %s: %v", path, err)
			server.WriteError(w, status, message)
		},
	}

	circuit, ok := p.circuits[backend]
	if !ok {
		probeBase := parsedURL.Scheme + "://" + parsedURL.Host
		if parsedURL.Scheme == "unix" {
			probeBase = "http://unix"
		}
		circuit = NewCircuit(backend, circuitSettings, healthProbe(&http.Client{Transport: transport}, probeBase))
		p.circuits[backend] = circuit
	}

	p.routes = append(p.routes, route{
		Path:   path,
		Suffix: suffix,
		Backend: &Backend{
			Name:          backend,
			Timeout:       time.Duration(timeout) * time.Second,
			URL:           parsedURL,
			ReverseProxy:  reverseProxy,
			Circuit:       circuit,
			Transport:     transport,
			CacheDuration: time.Duration(max(0, cacheDuration)) * time.Second,
			Validator:     NewRouteValidator(validatorCfg),
		},
	})

	return nil
}

func RouteKey(path, suffix string) string {
	if suffix == "" {
		return path
	}
	return path + "*" + suffix
}

func (p *Proxy) match(requestPath string) *route {
	var best *route
	bestScore := 0
	for i := range p.routes {
		rt := &p.routes[i]
		if !matchPath(requestPath, rt.Path) {
			continue
		}
		if rt.Suffix != "" && !strings.HasSuffix(requestPath, rt.Suffix) {
			continue
		}
		score := len(rt.Path)
		if rt.Suffix != "" {
			score += len(rt.Suffix) + 1000
		}
		if score > bestScore {
			best = rt
			bestScore = score
		}
	}
	return best
}

func (p *Proxy) BackendForPath(path string) string {
	if rt := p.match(path); rt != nil {
		return rt.Backend.Name
	}
	return ""
}

func (p *Proxy) Route(requestPath string) (string, bool) {
	rt := p.match(requestPath)
	if rt == nil {
		return "", false
	}
	return RouteKey(rt.Path, rt.Suffix), true
}

func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rt := p.match(r.URL.Path)
	if rt == nil {
		http.Error(w, "Not Found", http.StatusNotFound)
		return
	}
	backend := rt.Backend
	routeName := RouteKey(rt.Path, rt.Suffix)

	var body []byte
	var err error

	if backend.Validator.Enabled() || (p.cache.Enabled() && backend.CacheDuration > 0) {
		body, err = DrainRequestBody(r)
		if err != nil {
			logger.Printf("proxy", "Failed to read request body: %v", err)
			http.Error(w, "Bad Request", http.StatusBadRequest)
			return
		}
	}

	if backend.Validator.Enabled() {
		if !backend.Validator.ValidateQuery(r.URL.Query()) {
			metrics.ValidationRejected.WithLabelValues(routeName, "query").Inc()
			logger.Printf("proxy", "REJECTED invalid query: %s %s", r.Method, r.URL.Path)
			http.Error(w, "Bad Request: invalid query parameters", http.StatusBadRequest)
			return
		}

		if !backend.Validator.ValidateBody(body) {
			metrics.ValidationRejected.WithLabelValues(routeName, "body").Inc()
			logger.Printf("proxy", "REJECTED invalid body: %s %s", r.Method, r.URL.Path)
			http.Error(w, "Bad Request: invalid request body", http.StatusBadRequest)
			return
		}
	}

	cacheEnabled := p.cache.Enabled() && backend.CacheDuration > 0
	var cacheKey string

	if cacheEnabled {
		cacheKey = p.cache.GenerateKey(r, body)

		if cached, ok := p.cache.Get(cacheKey); ok {
			metrics.CacheHits.WithLabelValues(routeName).Inc()
			logger.Printf("debug-cache", "CACHE HIT: %s %s", r.Method, r.URL.Path)

			for k, v := range cached.Headers {
				for _, val := range v {
					w.Header().Add(k, val)
				}
			}
			w.Header().Set("X-Cache", "HIT")
			w.WriteHeader(cached.StatusCode)
			w.Write(cached.Body)
			return
		}

		metrics.CacheMisses.WithLabelValues(routeName).Inc()
		logger.Printf("debug-cache", "CACHE MISS: %s %s", r.Method, r.URL.Path)
	}

	if retryAfter, ok := backend.Circuit.Allow(); !ok {
		w.Header().Set("Retry-After", strconv.Itoa(max(1, int(math.Ceil(retryAfter.Seconds())))))
		server.WriteError(w, http.StatusServiceUnavailable, "backend unavailable")
		return
	}

	if cacheEnabled {
		w.Header().Set("X-Cache", "MISS")
	}
	ex := &exchange{backend: backend, started: time.Now(), cache: p.cache, cacheKey: cacheKey}
	ctx, cancel := context.WithTimeout(context.WithValue(r.Context(), exchangeKey{}, ex), backend.Timeout)
	defer cancel()
	backend.ReverseProxy.ServeHTTP(w, r.WithContext(ctx))
}

func isDeadline(ctx context.Context, err error) bool {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func matchPath(requestPath, routePath string) bool {
	return len(requestPath) >= len(routePath) && requestPath[:len(routePath)] == routePath
}
