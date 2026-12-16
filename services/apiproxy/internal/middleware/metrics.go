package middleware

import (
	"context"
	"net/http"
	"strconv"
	"time"

	"github.com/greymass/roborovski/services/apiproxy/internal/metrics"
)

type routeKey struct{}

type RouteResolver func(path string) (string, bool)

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	if s.status == 0 && (code >= 200 || code == http.StatusSwitchingProtocols) {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

func (s *statusRecorder) Unwrap() http.ResponseWriter {
	return s.ResponseWriter
}

func RouteLabel(r *http.Request) string {
	if route, ok := r.Context().Value(routeKey{}).(string); ok {
		return route
	}
	return metrics.UnmatchedRoute
}

func MetricsMiddleware(resolve RouteResolver, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		route := metrics.UnmatchedRoute
		if name, ok := resolve(r.URL.Path); ok {
			route = name
		}
		r = r.WithContext(context.WithValue(r.Context(), routeKey{}, route))
		rec := &statusRecorder{ResponseWriter: w}
		defer func() {
			status := rec.status
			if status == 0 {
				status = http.StatusOK
			}
			labels := []string{route, metrics.MethodLabel(r.Method), strconv.Itoa(status)}
			metrics.RequestsTotal.WithLabelValues(labels...).Inc()
			metrics.RequestDuration.WithLabelValues(labels...).Observe(time.Since(start).Seconds())
		}()
		next.ServeHTTP(rec, r)
	})
}
