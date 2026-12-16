package main

import (
	"context"
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/greymass/roborovski/libraries/config"
	"github.com/greymass/roborovski/libraries/logger"
	"github.com/greymass/roborovski/libraries/profiler"
	"github.com/greymass/roborovski/libraries/server"
	"github.com/greymass/roborovski/services/apiproxy/internal/docs"
	"github.com/greymass/roborovski/services/apiproxy/internal/middleware"
	"github.com/greymass/roborovski/services/apiproxy/internal/openapi"
	"github.com/greymass/roborovski/services/apiproxy/internal/proxy"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var Version = "dev"

var (
	productionCategories = []string{"startup", "http", "proxy", "circuit", "profiler"}
	debugCategories      = []string{"debug", "debug-proxy", "debug-cache"}
	allCategories        = append(append([]string{}, productionCategories...), debugCategories...)
)

func main() {
	config.CheckVersion(Version)

	cfg, err := loadConfig("")
	if err != nil {
		logger.Fatal("Failed to load config: %v", err)
	}

	logger.RegisterCategories(allCategories...)
	if cfg.Debug {
		logger.SetMinLevel(logger.LevelDebug)
		logger.SetCategoryFilter(nil)
	} else {
		logger.SetCategoryFilter(cfg.LogFilter)
	}
	logger.EnableCategories(optionLogCategories(cfg)...)

	if cfg.LogFile != "" {
		if err := logger.SetLogFile(cfg.LogFile); err != nil {
			logger.Fatal("Failed to open log file %s: %v", cfg.LogFile, err)
		}
		defer logger.Close()
		logger.Printf("startup", "Logging to file: %s", cfg.LogFile)
	}

	if cfg.Debug {
		logger.Printf("startup", "Debug mode enabled")
	}

	if cfg.GOGC > 0 {
		debug.SetGCPercent(cfg.GOGC)
	}

	runtime.GOMAXPROCS(cfg.Workers)

	if cfg.Profile {
		profiler.EnableBlockProfiling()
		profiler.Start(profiler.Config{
			ServiceName: "apiproxy",
			Interval:    time.Duration(cfg.ProfileInterval) * time.Second,
		})
		defer profiler.Stop()
	}

	clientIP, err := middleware.NewClientIP(middleware.ClientIPConfig{
		TrustedProxies:     cfg.TrustedProxies,
		Header:             cfg.ClientIPHeader,
		RequireTrustedPeer: cfg.RequireTrustedProxy,
	})
	if err != nil {
		logger.Fatal("Failed to configure client IP: %v", err)
	}

	proxyHandler := proxy.NewProxy(cfg.GlobalCacheDuration > 0)
	rateLimiter := newRateLimiter(cfg, proxyHandler)

	openapiAggregator := openapi.NewAggregator(
		"Roborovski API",
		"Unified blockchain history API aggregating multiple backend services",
		Version,
		60*time.Second,
		proxyHandler.BackendForPath,
	)

	circuitSettings := proxy.CircuitSettings{
		Threshold:    cfg.CircuitBreakerThreshold,
		OpenDuration: time.Duration(cfg.CircuitBreakerOpenDuration) * time.Second,
	}

	for _, route := range cfg.Routes {
		validatorCfg := proxy.GetDefaultValidator(route.Path, route.Suffix)

		if err := proxyHandler.AddBackend(route.Path, route.Suffix, route.Backend, route.Timeout, route.CacheDuration, validatorCfg, circuitSettings); err != nil {
			logger.Fatal("Failed to add backend for %s: %v", route.Path, err)
		}

		openapiAggregator.AddRoute(route.Path, route.Backend)

		cacheStatus := "disabled"
		if route.CacheDuration > 0 {
			cacheStatus = fmt.Sprintf("%ds", route.CacheDuration)
		}
		validationStatus := "disabled"
		if validatorCfg != nil {
			validationStatus = "enabled"
		}
		routeDesc := route.Path
		if route.Suffix != "" {
			routeDesc = route.Path + "*" + route.Suffix
		}
		logger.Printf("startup", "Registered route: %s -> %s (cache: %s, validation: %s)", routeDesc, route.Backend, cacheStatus, validationStatus)
	}

	mux := newProxyMux(proxyHandler, cfg.MaxConcurrentRequests)

	mux.Handle("/openapi.json", openapiAggregator.Handler())
	mux.Handle("/openapi.yaml", openapiAggregator.Handler())

	docsHandler := docs.Handler(docs.Config{
		Title:       "Roborovski API",
		Description: "Unified blockchain history API aggregating multiple backend services",
		SpecURL:     "/openapi.json",
		Theme:       "default",
		DarkMode:    true,
	})
	mux.Handle("/docs", docsHandler)
	mux.Handle("/docs/", docsHandler)

	handler := middleware.CorrelationMiddleware(
		middleware.MetricsMiddleware(proxyHandler.Route,
			clientIP.Middleware(
				middleware.LoggingMiddleware(
					rateLimiter.Middleware(mux),
				),
			),
		),
	)

	httpServer := &http.Server{
		Handler:      handler,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: cfg.WriteTimeout(),
		IdleTimeout:  120 * time.Second,
	}

	if cfg.PprofPort != "" {
		go func() {
			pprofAddr := "localhost:" + cfg.PprofPort
			logger.Printf("startup", "Starting pprof server on %s", pprofAddr)
			if err := http.ListenAndServe(pprofAddr, nil); err != nil {
				logger.Printf("startup", "pprof server failed: %v", err)
			}
		}()
	}

	if cfg.MetricsListen != "none" && cfg.MetricsListen != "" {
		metricsMux := http.NewServeMux()
		metricsMux.Handle("/metrics", promhttp.Handler())
		metricsListener := server.SocketListen(cfg.MetricsListen)
		go func() {
			if err := http.Serve(metricsListener, metricsMux); err != nil {
				logger.Printf("startup", "metrics server failed: %v", err)
			}
		}()
		logger.Printf("startup", "Metrics server listening on %s", cfg.MetricsListen)
	}

	logger.Printf("startup", "Starting apiproxy %s", Version)

	if cfg.HTTPListen != "none" && cfg.HTTPListen != "" {
		tcpListener := server.SocketListen(cfg.HTTPListen)
		go httpServer.Serve(tcpListener)
		logger.Printf("startup", "  http-listen: %s", cfg.HTTPListen)
	}
	if cfg.HTTPSocket != "none" && cfg.HTTPSocket != "" {
		unixListener := server.SocketListen(cfg.HTTPSocket)
		go httpServer.Serve(unixListener)
		logger.Printf("startup", "  http-socket: %s", cfg.HTTPSocket)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop

	logger.Printf("startup", "Shutting down gracefully...")

	ctx, cancel := context.WithTimeout(context.Background(), cfg.WriteTimeout())
	defer cancel()

	if err := httpServer.Shutdown(ctx); err != nil {
		logger.Printf("startup", "Server shutdown error: %v", err)
	}

	logger.Printf("startup", "Server stopped")
}
