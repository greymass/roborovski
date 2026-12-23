package main

import (
	"context"
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/config"
	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/greymass/roborovski/libraries/logger"
	"github.com/greymass/roborovski/libraries/profiler"
	"github.com/greymass/roborovski/libraries/server"
	"github.com/greymass/roborovski/services/actionindex/internal"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var Version = "dev"

var (
	productionCategories = []string{"startup", "sync", "http", "pebble", "timing", "profiler", "stream"}
	debugCategories      = []string{"debug", "debug-pebble", "debug-index", "debug-query", "debug-perf", "debug-timing", "debug-chunks"}
	allCategories        = append(append([]string{}, productionCategories...), debugCategories...)
)

var acceptHTTP atomic.Bool

func main() {
	config.CheckVersion(Version)

	cfg, err := loadConfig(os.Args[1:])
	if err != nil {
		logger.Fatal("Config error: %v", err)
	}

	logger.RegisterCategories(allCategories...)
	if cfg.Debug {
		logger.SetMinLevel(logger.LevelDebug)
		logger.SetCategoryFilter(nil)
		logger.Printf("debug-perf", "Debug logging enabled - all categories active")
	} else if cfg.Inspect || cfg.Compact || cfg.UpgradeDB {
		logger.SetMinLevel(logger.LevelDebug)
		logger.SetCategoryFilter([]string{"startup", "pebble", "debug-pebble"})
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

	if cfg.GOGC > 0 {
		debug.SetGCPercent(cfg.GOGC)
	}

	runtime.GOMAXPROCS(cfg.Workers)

	logger.Printf("startup", "actionindex %s starting...", Version)

	if cfg.Inspect {
		internal.InspectDatabase(cfg.IndexStorage)
		return
	}

	if cfg.UpgradeDB {
		if err := internal.UpgradeDatabase(cfg.IndexStorage); err != nil {
			logger.Fatal("Database upgrade failed: %v", err)
		}
		logger.Printf("startup", "Done")
		return
	}

	memoryTotal, err := internal.ResolveMemoryTotal(cfg.MemoryLimitGB)
	if err != nil && !cfg.Compact {
		logger.Fatal("%v", err)
	}
	if memoryTotal.Bytes > 0 {
		debug.SetMemoryLimit(memoryTotal.Bytes)
	}

	if err := internal.InitOpenAPI(Version); err != nil {
		logger.Fatal("Failed to load OpenAPI spec: %v", err)
	}
	if err := internal.ValidateOpenAPIRoutes(cfg.DebugEndpoints); err != nil {
		logger.Fatal("%v", err)
	}

	logger.Printf("startup", "Storage:")
	logger.Printf("startup", "  index-storage: %s", cfg.IndexStorage)
	logger.Printf("startup", "  history-source: %s", cfg.HistorySource)
	if cfg.SyncSource != "" {
		logger.Printf("startup", "  sync-source: %s", cfg.SyncSource)
	}
	if cfg.ABISource != "" {
		logger.Printf("startup", "  abi-source: %s", cfg.ABISource)
	} else {
		logger.Printf("startup", "  abi-source: (not set, action data will not be decoded)")
	}

	memTableSizeMB := cfg.MemTableSizeMB
	if memTableSizeMB <= 0 {
		memTableSizeMB = 256
	}
	if memTableSizeMB < 64 {
		memTableSizeMB = 64
	}
	if memTableSizeMB > 2048 {
		memTableSizeMB = 2048
	}

	memtables := internal.PlanMemtables(memoryTotal.Bytes, memTableSizeMB, cfg.MemTableStopThreshold)
	memTableStopThreshold := memtables.StopThreshold
	totalMemTableBuffer := memTableSizeMB * memTableStopThreshold

	logger.Printf("startup", "Indexing:")
	logger.Printf("startup", "  workers: %d", cfg.Workers)
	logger.Printf("startup", "  compactors: %d", cfg.Compactors)
	logger.Printf("startup", "  pebble-cache-size-mb: %d MB", cfg.PebbleCacheSizeMB)
	logger.Printf("startup", "  blockindex-cache: %v", cfg.BlockIndexCache)
	logger.Printf("startup", "  lru-cache-slices: %d", cfg.LRUCacheSlices)
	logger.Printf("startup", "  gogc: %d", cfg.GOGC)
	logger.Printf("startup", "  read-only: %v", cfg.ReadOnly)
	logger.Printf("startup", "  memory-limit: %.1f GiB (%s)", float64(memoryTotal.Bytes)/(1<<30), memoryTotal.Source)
	logger.Printf("startup", "  memtable-size: %d MB (calculated)", memTableSizeMB)
	logger.Printf("startup", "  memtable-threshold: %d (calculated, total buffer: %d MB)", memTableStopThreshold, totalMemTableBuffer)
	if len(cfg.IgnoredActions) > 0 {
		logger.Printf("startup", "  ignored-actions: %v", cfg.IgnoredActions)
	}

	logger.Printf("startup", "API:")
	if cfg.HTTPListen != "" && cfg.HTTPListen != "none" {
		logger.Printf("startup", "  http-listen: %s", cfg.HTTPListen)
	}
	if cfg.HTTPSocket != "" && cfg.HTTPSocket != "none" {
		logger.Printf("startup", "  http-socket: %s", cfg.HTTPSocket)
	}
	logger.Printf("startup", "  omit-null-fields: %v", cfg.OmitNullFields)

	logger.Printf("startup", "Logging:")
	logger.Printf("startup", "  log-filter: %s", strings.Join(cfg.LogFilter, ", "))
	if cfg.Timing {
		logger.Printf("startup", "  timing: enabled (bulk sync metrics)")
	}
	if cfg.QueryTrace {
		logger.Printf("startup", "  query-trace: enabled (index performance per request)")
	}

	if cfg.Profile {
		logger.Println("startup", "")
		logger.Printf("startup", "Profiling: enabled (interval %ds)", cfg.ProfileInterval)
	}

	if cfg.Debug || cfg.DebugEndpoints || cfg.PprofPort != "" {
		logger.Println("startup", "")
		logger.Printf("startup", "Debugging:")
		if cfg.Debug {
			logger.Printf("startup", "  debug: %v", cfg.Debug)
		}
		if cfg.DebugEndpoints {
			logger.Printf("startup", "  debug-endpoints: %v", cfg.DebugEndpoints)
		}
		if cfg.PprofPort != "" {
			logger.Printf("startup", "  pprof-port: %s", cfg.PprofPort)
		}
	}

	logger.Println("startup", "")

	if cfg.PprofPort != "" {
		go func() {
			addr := "localhost:" + cfg.PprofPort
			if err := http.ListenAndServe(addr, nil); err != nil {
				logger.Printf("startup", "pprof server error: %v", err)
			}
		}()
	}

	if cfg.Profile {
		profiler.EnableBlockProfiling()
		profiler.Start(profiler.Config{
			ServiceName: "actionindex",
			Interval:    time.Duration(cfg.ProfileInterval) * time.Second,
		})
	}

	storeCfg := internal.StoreConfig{
		MemTableSizeMB:        memTableSizeMB,
		MemTableStopThreshold: memTableStopThreshold,
		Compactors:            cfg.Compactors,
		CacheSizeMB:           cfg.PebbleCacheSizeMB,
	}
	store, err := internal.NewStore(cfg.IndexStorage, cfg.ReadOnly, storeCfg)
	if err != nil {
		logger.Fatal("Failed to open database: %v", err)
	}

	if cfg.Compact {
		logger.Printf("startup", "Running full Pebble compaction...")
		start := time.Now()
		endKey := make([]byte, 32)
		for i := range endKey {
			endKey[i] = 0xff
		}
		if err := store.DB().Compact(context.Background(), []byte{0x00}, endKey, true); err != nil {
			logger.Fatal("Compaction failed: %v", err)
		}
		logger.Printf("startup", "Compaction complete in %v", time.Since(start))
		store.Close()
		logger.Printf("startup", "Done")
		return
	}

	indexes, err := internal.NewIndexes(store.DB(), cfg.IndexStorage)
	if err != nil {
		logger.Fatal("Failed to create indexes: %v", err)
	}

	if cfg.ReadOnly || strings.HasPrefix(cfg.SyncSource, "stream://") {
		indexes.SetBulkMode(false)
	}
	promauto.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "actionindex_indexed_head_block",
		Help: "Last block actionindex has committed to its index.",
	}, func() float64 {
		lib, _, _ := indexes.GetProperties()
		return float64(lib)
	})

	libNum, _, _ := indexes.GetProperties()
	startBlock := libNum + 1
	if startBlock == 1 {
		startBlock = 2
	}

	var syncReader corereader.Reader
	var queryReader corereader.Reader

	if corereader.IsHTTPSource(cfg.HistorySource) {
		logger.Warning("history-source is an HTTP URL. This will be slower than a direct filesystem path.")
	}

	queryReaderOpts := corereader.QueryReaderOptions()
	queryReaderOpts.BlockCacheSizeMB = cfg.BlockCacheSizeMB
	queryReaderOpts.LRUCacheSlices = cfg.LRUCacheSlices
	if cfg.BlockIndexCache {
		queryReaderOpts.BlockIndexCachePath = filepath.Join(cfg.IndexStorage, "blockindex.cache")
	}
	queryOpenCfg := corereader.DefaultOpenConfig()
	queryOpenCfg.StartBlock = startBlock
	queryOpenCfg.SliceReaderOptions = &queryReaderOpts

	queryReader, err = corereader.Open(cfg.HistorySource, queryOpenCfg)
	if err != nil {
		logger.Fatal("Failed to open query reader: %v", err)
	}

	if cfg.SyncSource != "" {
		syncReaderOpts := corereader.SyncReaderOptions()
		syncOpenCfg := corereader.DefaultOpenConfig()
		syncOpenCfg.StartBlock = startBlock
		syncOpenCfg.SliceReaderOptions = &syncReaderOpts
		if unwrapper, ok := queryReader.(interface {
			GetBaseReader() corereader.BaseReader
		}); ok {
			syncOpenCfg.QueryReader = unwrapper.GetBaseReader()
		}

		syncReader, err = corereader.Open(cfg.SyncSource, syncOpenCfg)
		if err != nil {
			logger.Fatal("Failed to open sync reader: %v", err)
		}
	} else {
		syncReaderOpts := corereader.SyncReaderOptions()
		syncOpenCfg := corereader.DefaultOpenConfig()
		syncOpenCfg.StartBlock = startBlock
		syncOpenCfg.SliceReaderOptions = &syncReaderOpts

		syncReader, err = corereader.Open(cfg.HistorySource, syncOpenCfg)
		if err != nil {
			logger.Fatal("Failed to open sync reader: %v", err)
		}
	}

	var abis *abicache.Verified
	if cfg.ABISource != "" {
		coreRoot := ""
		if isLocalDir(cfg.HistorySource) {
			coreRoot = cfg.HistorySource
		}
		abis = abicache.NewVerified(coreRoot, cfg.ABISource, logABIState(cfg.ABISource))
		abis.Run(100 * time.Millisecond)
	}

	libNum, headNum, err := indexes.GetProperties()
	if err != nil {
		logger.Printf("startup", "Fresh database, starting from block 2")
	} else {
		logger.Printf("startup", "Database state: LIB=%d HEAD=%d", libNum, headNum)
	}

	memory := internal.DivideMemory(memoryTotal, memtables, internal.FixedMemory{
		LiveHeap:    internal.MeasureLiveHeap(),
		PebbleCache: cfg.PebbleCacheSizeMB << 20,
		BlockCache:  cfg.BlockCacheSizeMB << 20,
	})
	if !cfg.ReadOnly {
		var largest corereader.SliceCost
		if unwrapper, ok := syncReader.(interface {
			GetBaseReader() corereader.BaseReader
		}); ok {
			if sr, ok := unwrapper.GetBaseReader().(*corereader.SliceReader); ok {
				largest = corereader.LargestSliceCost(sr.GetSliceInfos(), startBlock)
			}
		}
		if err := memory.CheckSliceFloor(largest, memTableSizeMB, cfg.MemTableStopThreshold); err != nil {
			logger.Fatal("%v", err)
		}
	}
	logger.Printf("startup", "memory: %s", memory)

	acceptHTTP.Store(true)

	rpcMux := http.NewServeMux()
	rpcMux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		handleRPC(cfg, store, indexes, queryReader, abis, w, r)
	})
	httpServer := &http.Server{Handler: rpcMux}

	if cfg.HTTPListen != "" && cfg.HTTPListen != "none" {
		tcpListener := server.SocketListen(cfg.HTTPListen)
		go httpServer.Serve(tcpListener)
	}
	if cfg.HTTPSocket != "" && cfg.HTTPSocket != "none" {
		unixListener := server.SocketListen(cfg.HTTPSocket)
		go httpServer.Serve(unixListener)
	}

	if cfg.MetricsListen != "none" && cfg.MetricsListen != "" {
		prometheus.Unregister(collectors.NewGoCollector())
		prometheus.MustRegister(collectors.NewGoCollector(collectors.WithGoCollectorRuntimeMetrics(collectors.GoRuntimeMetricsRule{
			Matcher: regexp.MustCompile(`^/(gc/heap/live|memory/classes/(total|heap/released)|cpu/classes/(total|gc/total)):`),
		})))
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

	var syncer *internal.Syncer
	var timing *internal.SyncTiming
	var broadcaster *internal.ActionBroadcaster
	var streamServer *internal.StreamServer
	if !cfg.ReadOnly {
		if cfg.Timing || cfg.Debug {
			timing = internal.NewSyncTiming()
			timing.SetStore(store)
			timing.StartReporter(3 * time.Second)
			logger.Printf("startup", "Sync timing metrics enabled (reporting every 3s)")

			indexes.SetTiming(timing)
		}
		broadcaster = internal.NewActionBroadcaster()

		if (cfg.StreamListen != "" && cfg.StreamListen != "none") || (cfg.StreamSocket != "" && cfg.StreamSocket != "none") {
			var baseReader corereader.BaseReader
			if unwrapper, ok := queryReader.(interface {
				GetBaseReader() corereader.BaseReader
			}); ok {
				baseReader = unwrapper.GetBaseReader()
			}

			streamServer = internal.NewStreamServer(
				broadcaster,
				indexes,
				baseReader,
				abis,
				cfg.StreamMaxClients,
				cfg.StreamHeartbeatInterval,
				cfg.StreamMaxCatchups,
			)

			if cfg.StreamSocket != "" && cfg.StreamSocket != "none" {
				if err := streamServer.StartTCP(cfg.StreamSocket); err != nil {
					logger.Fatal("Failed to start streaming TCP server: %v", err)
				}
			}
			if cfg.StreamListen != "" && cfg.StreamListen != "none" {
				if err := streamServer.StartWebSocket(cfg.StreamListen); err != nil {
					logger.Fatal("Failed to start streaming WebSocket server: %v", err)
				}
			}

			streamServer.StartStatsLogger(30 * time.Second)
		}

		syncer = internal.NewSyncer(indexes, store, syncReader, cfg, memory, timing, broadcaster)
		if err := syncer.Start(); err != nil {
			logger.Fatal("Failed to start syncer: %v", err)
		}
	}

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	logger.Printf("startup", "Service running. Press Ctrl+C to stop.")
	<-sigChan

	logger.Printf("startup", "Shutting down...")
	acceptHTTP.Store(false)

	if cfg.Profile {
		profiler.Stop()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	httpServer.Shutdown(ctx)

	if timing != nil {
		timing.Stop()
	}

	syncReader.Close()
	queryReader.Close()

	if syncer != nil {
		syncer.Stop()
	}

	if streamServer != nil {
		streamServer.Close()
	}

	if broadcaster != nil {
		broadcaster.Close()
	}

	abis.Close()

	logger.Printf("startup", "Closing indexes...")
	if err := indexes.Close(); err != nil {
		logger.Printf("startup", "Error closing indexes: %v", err)
	}

	logger.Printf("startup", "Closing database (may take time for pending compactions)...")
	store.Close()
	logger.Printf("startup", "Shutdown complete")
}

func handleRPC(
	cfg *internal.Config,
	store *internal.Store,
	indexes internal.ActionIndexer,
	reader corereader.Reader,
	abis *abicache.Verified,
	w http.ResponseWriter,
	r *http.Request,
) {
	defer func() {
		if rec := recover(); rec != nil {
			logger.Printf("http", "Recovered from panic in RPC handler: %v", rec)
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		}
	}()

	if !acceptHTTP.Load() {
		http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
		return
	}

	path := r.URL.Path

	switch {
	case path == "/health":
		internal.HandleHealth(indexes, w)
	case path == "/openapi.json" || path == "/openapi.yaml":
		internal.HandleOpenAPI(cfg.DebugEndpoints, w, r)
	case path == "/v1/history/get_actions":
		internal.HandleGetActions(cfg, store, indexes, reader, abis, w, r)
	case strings.HasPrefix(path, "/account/") && strings.HasSuffix(path, "/activity"):
		internal.HandleAccountActivity(cfg, store, indexes, reader, abis, w, r)
	case strings.HasPrefix(path, "/account/") && strings.HasSuffix(path, "/usage"):
		internal.HandleAccountUsage(cfg, store, indexes, reader, abis, w, r)
	case strings.HasPrefix(path, "/account/") && strings.HasSuffix(path, "/log"):
		internal.HandleAccountLog(cfg, store, indexes, reader, abis, w, r)
	case strings.HasPrefix(path, "/account/") && strings.HasSuffix(path, "/stats"):
		internal.HandleAccountStats(indexes, w, r)
	case strings.HasPrefix(path, "/action/"):
		internal.HandleAction(cfg, reader, abis, w, r)
	case strings.HasPrefix(path, "/debug/"):
		if !cfg.DebugEndpoints {
			http.Error(w, "debug endpoints not enabled (use --debug-endpoints)", http.StatusNotFound)
			return
		}
		handleDebugEndpoint(indexes, reader, w, r, path)
	default:
		http.Error(w, fmt.Sprintf("Unknown endpoint: %s", path), http.StatusNotFound)
	}
}

func handleDebugEndpoint(indexes internal.ActionIndexer, reader corereader.Reader, w http.ResponseWriter, r *http.Request, path string) {
	switch path {
	case "/debug/account":
		if idx, ok := indexes.(*internal.Indexes); ok {
			internal.HandleDebugAccount(idx, w, r)
		} else {
			http.Error(w, "debug endpoints not available", http.StatusNotImplemented)
		}
	case "/debug/timemap":
		if idx, ok := indexes.(*internal.Indexes); ok {
			internal.HandleDebugTimeMap(idx, w, r)
		} else {
			http.Error(w, "debug endpoints not available", http.StatusNotImplemented)
		}
	case "/debug/seq":
		if idx, ok := indexes.(*internal.Indexes); ok {
			internal.HandleDebugSeqLookup(idx, w, r)
		} else {
			http.Error(w, "debug endpoints not available", http.StatusNotImplemented)
		}
	case "/debug/chunk":
		if idx, ok := indexes.(*internal.Indexes); ok {
			internal.HandleDebugChunkNear(idx, w, r)
		} else {
			http.Error(w, "debug endpoints not available", http.StatusNotImplemented)
		}
	case "/debug/seq-to-date":
		if idx, ok := indexes.(*internal.Indexes); ok {
			internal.HandleDebugSeqToDate(idx, w, r)
		} else {
			http.Error(w, "debug endpoints not available", http.StatusNotImplemented)
		}
	case "/debug/read-chunk":
		if idx, ok := indexes.(*internal.Indexes); ok {
			internal.HandleDebugReadChunk(idx, w, r)
		} else {
			http.Error(w, "debug endpoints not available", http.StatusNotImplemented)
		}
	case "/debug/wal":
		if idx, ok := indexes.(*internal.Indexes); ok {
			internal.HandleDebugWALStatus(idx, w, r)
		} else {
			http.Error(w, "debug endpoints not available", http.StatusNotImplemented)
		}
	case "/debug/scan-contract-action":
		if idx, ok := indexes.(*internal.Indexes); ok {
			internal.HandleDebugScanContractAction(idx, w, r)
		} else {
			http.Error(w, "debug endpoints not available", http.StatusNotImplemented)
		}
	case "/debug/slice":
		if unwrapper, ok := reader.(interface {
			GetBaseReader() corereader.BaseReader
		}); ok {
			if sr, ok := unwrapper.GetBaseReader().(*corereader.SliceReader); ok {
				internal.HandleDebugSliceStats(sr, w, r)
				return
			}
		}
		http.Error(w, "slice debug only available with local reader", http.StatusNotImplemented)
	case "/debug/block":
		internal.HandleDebugBlock(reader, w, r)
	case "/debug/action":
		internal.HandleDebugAction(reader, w, r)
	case "/debug/search-account-in-block":
		internal.HandleDebugSearchAccountInBlock(reader, w, r)
	case "/debug/filter-block":
		internal.HandleDebugFilterBlock(reader, w, r)
	default:
		http.Error(w, fmt.Sprintf("Unknown debug endpoint: %s", path), http.StatusNotFound)
	}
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
