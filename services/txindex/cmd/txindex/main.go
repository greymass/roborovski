package main

import (
	"context"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/config"
	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/greymass/roborovski/libraries/logger"
	"github.com/greymass/roborovski/libraries/profiler"
	"github.com/greymass/roborovski/libraries/server"
	"github.com/greymass/roborovski/services/txindex/internal"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var Version = "dev"

func main() {
	config.CheckVersion(Version)

	cfg, err := loadConfig(os.Args[1:])
	if err != nil {
		logger.Fatal("Config error: %v", err)
	}

	logger.RegisterCategories("startup", "sync", "http", "debug", "timing", "debug-timing", "debug-query", "stats", "profiler")
	if cfg.Debug {
		logger.SetCategoryFilter(nil)
		logger.SetMinLevel(logger.LevelDebug)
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

	configureRuntime(cfg)

	logger.Printf("startup", "txindex %s starting...", Version)

	if err := internal.InitOpenAPI(Version); err != nil {
		logger.Fatal("Failed to load OpenAPI spec: %v", err)
	}
	if err := internal.ValidateOpenAPIRoutes(); err != nil {
		logger.Fatal("%v", err)
	}

	logger.Printf("startup", "Storage:")
	logger.Printf("startup", "  index-storage: %s", cfg.IndexPath)
	logger.Printf("startup", "  history-source: %s", cfg.HistorySource)
	if cfg.SyncSource != "" {
		logger.Printf("startup", "  sync-source: %s", cfg.SyncSource)
	}
	if cfg.ABIPath != "" {
		logger.Printf("startup", "  abi-source: %s", cfg.ABIPath)
	} else {
		logger.Printf("startup", "  abi-source: (not set, action data will not be decoded)")
	}

	logger.Printf("startup", "Indexing:")
	logger.Printf("startup", "  workers: %d", cfg.Workers)
	logger.Printf("startup", "  block-cache-size-mb: %d", cfg.BlockCacheMB)
	logger.Printf("startup", "  lru-cache-slices: %d", cfg.LRUCacheSlices)
	logger.Printf("startup", "  max-mapped-partitions: %d", cfg.MaxMappedPartitions)

	budget := internal.NewMapBudget(cfg, isLocalDir(cfg.HistorySource))
	mapLimit, err := internal.CheckMapCount(internal.MaxMapCountPath, budget)
	if err != nil {
		logger.Fatal("%v", err)
	}
	if mapLimit > 0 {
		logger.Printf("startup", "  vm.max_map_count: %d (txindex needs %d)", mapLimit, budget.Total())
	}

	logger.Printf("startup", "API:")
	if cfg.HTTPListen != "" && cfg.HTTPListen != "none" {
		logger.Printf("startup", "  http-listen: %s", cfg.HTTPListen)
	}
	if cfg.HTTPSocket != "" && cfg.HTTPSocket != "none" {
		logger.Printf("startup", "  http-socket: %s", cfg.HTTPSocket)
	}

	if cfg.Debug || cfg.PprofPort != "" || cfg.QueryTrace {
		logger.Printf("startup", "Debugging:")
		if cfg.Debug {
			logger.Printf("startup", "  debug: %v", cfg.Debug)
		}
		if cfg.QueryTrace {
			logger.Printf("startup", "  query-trace: enabled (index performance per request)")
		}
		if cfg.PprofPort != "" {
			logger.Printf("startup", "  pprof-port: %s", cfg.PprofPort)
		}
	}

	logger.Println("startup", "")

	if cfg.PprofPort != "" {
		go func() {
			addr := "localhost:" + cfg.PprofPort
			logger.Printf("startup", "Starting pprof on %s", addr)
			if err := http.ListenAndServe(addr, nil); err != nil {
				logger.Printf("startup", "pprof server error: %v", err)
			}
		}()
	}

	if cfg.Profile {
		profiler.EnableBlockProfiling()
		profiler.Start(profiler.Config{
			ServiceName: "txindex",
			Interval:    time.Duration(cfg.ProfileInterval) * time.Second,
		})
	}

	readerOpts := corereader.QueryReaderOptions()
	readerOpts.BlockCacheSizeMB = int64(cfg.BlockCacheMB)
	readerOpts.LRUCacheSlices = cfg.LRUCacheSlices

	openCfg := corereader.DefaultOpenConfig()
	openCfg.StartBlock = 2
	openCfg.SliceReaderOptions = &readerOpts

	reader, err := corereader.Open(cfg.HistorySource, openCfg)
	if err != nil {
		logger.Fatal("Failed to open history source: %v", err)
	}
	defer reader.Close()

	idx, err := internal.NewTrxIndex(cfg.IndexPath, reader)
	if err != nil {
		logger.Fatal("Failed to create transaction index: %v", err)
	}
	idx.LimitMappedPartitions(cfg.MaxMappedPartitions)
	promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "txindex_mapped_partitions",
		Help: "Index partitions memory-mapped by txindex.",
	}, func() float64 { return float64(internal.MappedPartitions()) })
	promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "txindex_indexed_head_block",
		Help: "Last block txindex has indexed.",
	}, func() float64 { return float64(idx.LastIndexedBlock()) })
	defer idx.Close()

	meta := idx.GetMeta()
	logger.Printf("startup", "Index state: mode=%s lastIndexed=%d lastMerged=%d bulkRuns=%d bulkLastBlock=%d",
		meta.Mode, meta.LastIndexedBlock, meta.LastMergedBlock, meta.BulkRunCount, meta.BulkLastBlock)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	blockSource, err := idx.OpenBlockSource(ctx, cfg)
	if err == context.Canceled {
		logger.Printf("startup", "Bulk sync interrupted. Restart to continue.")
		return
	}
	if err != nil {
		logger.Fatal("Failed to start sync: %v", err)
	}
	defer blockSource.Close()

	liveSyncer := internal.NewLiveSyncer(idx, blockSource, cfg)
	if err := liveSyncer.Start(); err != nil {
		logger.Fatal("Failed to start live syncer: %v", err)
	}

	var abis *abicache.Verified
	if cfg.ABIPath != "" {
		coreRoot := ""
		if isLocalDir(cfg.HistorySource) {
			coreRoot = cfg.HistorySource
		}
		abis = abicache.NewVerified(coreRoot, cfg.ABIPath, logABIState(cfg.ABIPath))
		abis.Run(100 * time.Millisecond)
		defer abis.Close()
	}

	rpcServer := internal.NewRPCServer(idx, reader, abis, cfg)

	if cfg.HTTPListen != "" && cfg.HTTPListen != "none" {
		tcpListener := server.SocketListen(cfg.HTTPListen)
		defer tcpListener.Close()
		go func() {
			logger.Printf("startup", "RPC server listening on %s", cfg.HTTPListen)
			if err := http.Serve(tcpListener, rpcServer); err != nil && err != http.ErrServerClosed {
				logger.Printf("http", "RPC server error: %v", err)
			}
		}()
	}
	if cfg.HTTPSocket != "" && cfg.HTTPSocket != "none" {
		unixListener := server.SocketListen(cfg.HTTPSocket)
		defer unixListener.Close()
		go func() {
			logger.Printf("startup", "RPC server listening on %s", cfg.HTTPSocket)
			if err := http.Serve(unixListener, rpcServer); err != nil && err != http.ErrServerClosed {
				logger.Printf("http", "RPC server error: %v", err)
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

	logger.Printf("startup", "Service running. Press Ctrl+C to stop.")
	<-ctx.Done()

	logger.Printf("startup", "Shutting down...")
	liveSyncer.Stop()
	if cfg.Profile {
		profiler.Stop()
	}
	logger.Printf("startup", "Shutdown complete")
}

func isLocalDir(source string) bool {
	if strings.Contains(source, "://") {
		return false
	}
	fi, err := os.Stat(source)
	return err == nil && fi.IsDir()
}

func logABIState(path string) func(abicache.VerifiedState, string) {
	return func(state abicache.VerifiedState, detail string) {
		switch state {
		case abicache.Served:
			logger.Printf("startup", "ABI cache %s: decoding actions, %s", path, detail)
		default:
			logger.Printf("warning", "ABI cache %s not served, actions are returned undecoded: %s", path, detail)
		}
	}
}

func configureRuntime(cfg *internal.Config) {
	if cfg.GOGC > 0 {
		debug.SetGCPercent(cfg.GOGC)
	}
	runtime.GOMAXPROCS(cfg.Workers)
}
