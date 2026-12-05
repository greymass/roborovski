package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

const UnmatchedRoute = "unmatched"

var DurationBuckets = append(append([]float64{}, prometheus.DefBuckets...), 15, 30, 60)

var (
	RequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "apiproxy_requests_total",
			Help: "Client requests by matched route, method and response code",
		},
		[]string{"route", "method", "code"},
	)

	RequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "apiproxy_request_duration_seconds",
			Help:    "Client request duration in seconds",
			Buckets: DurationBuckets,
		},
		[]string{"route", "method", "code"},
	)

	BackendRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "apiproxy_backend_requests_total",
			Help: "Requests sent to a backend by response code",
		},
		[]string{"backend", "code"},
	)

	BackendDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "apiproxy_backend_duration_seconds",
			Help:    "Backend request duration in seconds",
			Buckets: DurationBuckets,
		},
		[]string{"backend", "code"},
	)

	RateLimitExceeded = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "apiproxy_rate_limit_exceeded_total",
			Help: "Requests refused with 429 by route and the limit that refused them",
		},
		[]string{"route", "limit"},
	)

	CircuitBreakerOpen = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "apiproxy_circuit_breaker_open",
			Help: "Circuit breaker state (1 = open, 0 = closed)",
		},
		[]string{"backend"},
	)

	BackendProbesTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "apiproxy_backend_probes_total",
			Help: "Backend health probes by result",
		},
		[]string{"backend", "result"},
	)

	CacheHits = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "apiproxy_cache_hits_total",
			Help: "Cache hits by route",
		},
		[]string{"route"},
	)

	CacheMisses = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "apiproxy_cache_misses_total",
			Help: "Cache misses by route",
		},
		[]string{"route"},
	)

	ValidationRejected = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "apiproxy_validation_rejected_total",
			Help: "Requests rejected by validation by route and reason",
		},
		[]string{"route", "reason"},
	)

	RequestsInFlight = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "apiproxy_requests_in_flight",
			Help: "Proxied requests holding a max-concurrent-requests slot",
		},
	)

	ConcurrencyRejected = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "apiproxy_concurrency_rejected_total",
			Help: "Requests refused because max-concurrent-requests was reached",
		},
	)
)

var knownMethods = map[string]bool{
	http.MethodGet: true, http.MethodHead: true, http.MethodPost: true, http.MethodPut: true,
	http.MethodPatch: true, http.MethodDelete: true, http.MethodOptions: true,
	http.MethodConnect: true, http.MethodTrace: true,
}

func MethodLabel(method string) string {
	if knownMethods[method] {
		return method
	}
	return "other"
}
