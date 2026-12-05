package middleware

import (
	"net/http"

	"github.com/greymass/roborovski/libraries/server"
	"github.com/greymass/roborovski/services/apiproxy/internal/metrics"
)

func ConcurrencyMiddleware(limit int, next http.Handler) http.Handler {
	slots := make(chan struct{}, limit)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case slots <- struct{}{}:
			metrics.RequestsInFlight.Inc()
			defer func() {
				metrics.RequestsInFlight.Dec()
				<-slots
			}()
			next.ServeHTTP(w, r)
		default:
			metrics.ConcurrencyRejected.Inc()
			w.Header().Set("Retry-After", "1")
			server.WriteError(w, http.StatusServiceUnavailable, "server busy")
		}
	})
}
