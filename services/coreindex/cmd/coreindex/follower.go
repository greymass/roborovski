package main

import (
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/greymass/roborovski/libraries/coremanifest"
	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/greymass/roborovski/libraries/corestream"
	"github.com/greymass/roborovski/libraries/logger"
	"github.com/greymass/roborovski/libraries/server"
	"github.com/greymass/roborovski/services/coreindex/internal/follower"
	"github.com/greymass/roborovski/services/coreindex/internal/publish"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const followerPollInterval = 100 * time.Millisecond

func refusedFollowerFlags(cfg *Config) []string {
	var refused []string
	add := func(on bool, flag string) {
		if on {
			refused = append(refused, flag)
		}
	}
	add(cfg.Replay, "--replay")
	add(cfg.Verify, "--verify")
	add(cfg.VerifyOnly, "--verify-only")
	add(cfg.RepairSlice >= 0, "--repair-slice")
	add(cfg.RepairAll, "--repair-all")
	add(cfg.RebuildABIs, "--rebuild-abis")
	add(cfg.SliceDownloadURL != "", "--slice-download-url")
	add(cfg.TraceCleanupMode != "", "--trace-cleanup-mode")
	add(cfg.StartBlock > 0, "--start-block")
	return refused
}

func runFollower(cfg *Config, serverConfig *server.Config) {
	if refused := refusedFollowerFlags(cfg); len(refused) > 0 {
		logger.Fatal("--read-only serves storage another process writes; it refuses %s", strings.Join(refused, ", "))
	}
	abiPath := cfg.ABIPath
	if abiPath == "" {
		abiPath = filepath.Join(cfg.Path, "abis")
	}
	if _, err := os.Stat(cfg.Path); err != nil {
		logger.Fatal("Storage directory %s: %v", cfg.Path, err)
	}
	if err := publish.CheckStoreChain(cfg.Path, configuredChainID(cfg)); err != nil {
		logger.Fatal("Cannot serve storage: %v", err)
	}

	logger.Println("startup", "Serving storage another process writes (--read-only):")
	logger.Printf("startup", "  Core storage: %s (written by another process)", cfg.Path)
	logger.Printf("startup", "  ABI cache:    %s", abiPath)
	logger.Printf("startup", "  Published:    %s, polled every %v", coremanifest.PublishedPath(cfg.Path), followerPollInterval)

	opts := corereader.QueryReaderOptions()
	opts.DisableStatsReporter = true
	store := follower.NewStore(cfg.Path, opts, follower.Hooks{})
	defer store.Close()
	abis := store.FollowABI(abiPath)

	httpMux := rpcMux(func(w http.ResponseWriter, r *http.Request) {
		doHandleRPC(serverConfig, store, abis.Reader(), w, r)
	})
	var httpListeners []string
	for _, addr := range []string{cfg.HTTPListen, cfg.HTTPSocket} {
		if addr == "" || addr == "none" {
			continue
		}
		listener := server.SocketListen(addr)
		httpListeners = append(httpListeners, addr)
		go func(a string) {
			if err := http.Serve(listener, httpMux); err != nil {
				logger.Printf("http", "HTTP server on %s: %v", a, err)
			}
		}(addr)
	}
	if len(httpListeners) > 0 {
		serverConfig.AcceptHTTP = true
		logger.Printf("http", "HTTP API ready on %s", strings.Join(httpListeners, ", "))
	}
	if cfg.MetricsListen != "none" && cfg.MetricsListen != "" {
		metricsMux := http.NewServeMux()
		metricsMux.Handle("/metrics", promhttp.Handler())
		metricsListener := server.SocketListen(cfg.MetricsListen)
		go func() {
			if err := http.Serve(metricsListener, metricsMux); err != nil {
				logger.Printf("http", "metrics server failed: %v", err)
			}
		}()
		logger.Printf("http", "Metrics server listening on %s", cfg.MetricsListen)
	}
	startPprof(cfg.PprofPort)

	var streamServer *corestream.Server
	if cfg.StreamEnabled {
		streamServer = corestream.NewServer(&streamBlockProvider{store: store}, corestream.ServerConfig{
			MaxClients:        cfg.StreamMaxClients,
			HeartbeatInterval: 5 * time.Second,
			Debug:             cfg.Debug,
		})
		for _, addr := range []string{cfg.StreamListen, cfg.StreamSocket} {
			if addr == "" || addr == "none" {
				continue
			}
			if err := streamServer.Listen(addr); err != nil {
				logger.Fatal("Failed to start stream server on %s: %v", addr, err)
			}
		}
		defer streamServer.Close()
	}
	store.SetHooks(followerHooks(streamServer))

	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt, syscall.SIGTERM)
	signal.Ignore(syscall.SIGPIPE)

	ticker := time.NewTicker(followerPollInterval)
	defer ticker.Stop()
	var lastErr string
	for {
		select {
		case sig := <-signalChan:
			logger.Printf("shutdown", "Received %v, shutting down", sig)
			return
		case <-ticker.C:
		}
		err := store.Poll()
		if err != nil && err.Error() != lastErr {
			logger.Printf("warning", "Poll of the published view: %v", err)
		}
		lastErr = fmt.Sprint(err)
		if err == nil {
			lastErr = ""
		}
	}
}

func followerHooks(streamServer *corestream.Server) follower.Hooks {
	if streamServer == nil {
		return follower.Hooks{}
	}
	return follower.Hooks{
		Broadcast: streamServer.Broadcast,
		EpochChanged: func(m *coremanifest.Manifest) {
			n := streamServer.DisconnectAll(fmt.Sprintf("store reset to block %d (epoch %d)", m.Head, m.Epoch))
			logger.Printf("stream", "Disconnected %d stream clients after a reset to block %d", n, m.Head)
		},
		SetLive: func(live bool) {
			if streamServer.IsLiveMode() != live {
				streamServer.SetLiveMode(live)
			}
		},
	}
}
