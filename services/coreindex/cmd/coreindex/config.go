package main

import (
	"fmt"
	"math"
	"os"
	"time"

	"github.com/greymass/roborovski/libraries/config"
)

type Config struct {
	Debug            bool   `help:"Enable debug logging (all categories)"`
	Timing           bool   `help:"Enable detailed timing output during sync"`
	TracePath        string `name:"trace-dir" default:"./data" help:"Path to nodeos trace directory"`
	Stride           int    `default:"500" min:"1" max:"4294967295" help:"Trace file stride (blocks per trace file)"`
	GOGC             int    `name:"gogc" default:"100" min:"0" help:"Go GC target percentage; 0 leaves Go's own setting (the GOGC environment variable, or 100)"`
	Path             string `name:"index-storage" required:"true" default:"./coreindex.db" help:"Path to coreindex storage directory"`
	Workers          int    `default:"16" min:"1" max:"4294967295" help:"Worker threads for sync"`
	FlushInterval    int    `name:"flush-interval" default:"500" min:"1" max:"4294967295" help:"Flush state every N blocks"`
	SliceSize        int    `name:"slice-size" default:"10000" min:"1" max:"4294967295" help:"Blocks per slice"`
	MaxCachedSlices  int    `name:"max-cached-slices" default:"2" min:"1" help:"Max slices to keep in memory"`
	LogSliceInterval int    `name:"log-slice-interval" default:"100" min:"0" max:"4294967295" help:"Log slice creation every N slices; 0 turns these lines off"`
	StartBlock       int    `name:"start-block" default:"0" min:"0" max:"4294967295" help:"Start syncing from this block on an empty store; 0 starts from block 2"`
	Zstd             bool   `help:"Enable zstd compression"`
	ZstdLevel        int    `name:"zstd-level" default:"3" min:"1" max:"22" help:"Zstd compression level; release builds (no cgo) use four tiers: 1-2 fastest, 3-5 default, 6-9 better, 10 and above best; cgo builds use all 22 levels"`
	Verify           bool   `help:"Rebuild all glob indexes and report invalid slices, then exit"`
	PprofPort        string `name:"pprof-port" help:"Serve pprof on localhost at this port; empty or none disables it"`
	Profile          bool   `help:"Enable periodic CPU profiling"`
	ProfileInterval  int    `name:"profile-interval" default:"60" min:"1" max:"9223372036" help:"Profile logging interval in seconds"`
	Prefetchers      int    `default:"4" min:"1" max:"4294967295" help:"Parallel prefetch goroutines for reading trace files"`
	ReadOnly         bool   `name:"read-only" help:"Serve core storage and the ABI cache that another process writes, and write nothing"`

	HTTPListen    string `name:"http-listen" default:":9400" help:"HTTP API TCP address (use 'none' to disable)"`
	HTTPSocket    string `name:"http-socket" default:"./coreindex.sock" help:"HTTP API unix socket (use 'none' to disable)"`
	MetricsListen string `name:"metrics-listen" default:"none" help:"Metrics endpoint address (e.g., 'localhost:9090' or '/path/to/metrics.sock')"`

	StreamEnabled    bool   `name:"stream-enabled" default:"true" help:"Enable streaming API"`
	StreamListen     string `name:"stream-listen" default:":9401" help:"Streaming API TCP address (use 'none' to disable)"`
	StreamSocket     string `name:"stream-socket" default:"./corestream.sock" help:"Streaming API unix socket (use 'none' to disable)"`
	StreamMaxClients int    `name:"stream-max-clients" default:"10" min:"1" help:"Maximum concurrent stream clients"`

	TraceCleanupMode        string `name:"trace-cleanup-mode" help:"After each durable commit that adds blocks, 'delete' deletes and 'move' moves to trace-cleanup-archive-path every trace stride whose last block is at least trace-cleanup-block-delay blocks below the committed head; empty disables cleanup"`
	TraceCleanupArchivePath string `name:"trace-cleanup-archive-path" help:"Archive path for 'move' mode (required for move)"`
	TraceCleanupBlockDelay  int    `name:"trace-cleanup-block-delay" default:"10000" max:"4294967295" help:"Blocks the committed head must be past a trace stride's last block before cleanup deletes or moves that stride"`
	TraceCleanupDryRun      bool   `name:"trace-cleanup-dry-run" help:"Dry run mode: log actions without performing them"`

	LogFilter   []string `name:"log-filter" default:"startup,sync,http,stream" help:"Log category filter (comma-separated)"`
	LogFile     string   `name:"log-file" help:"Log output file path (logs to both stdout and file when set)"`
	LogInterval string   `name:"log-interval" default:"3" help:"Sync progress log interval in seconds, or a duration (500ms, 1s, 3s); 0 logs at every progress check"`

	SliceDownloadURL      string `name:"slice-download-url" help:"Base URL for downloading pre-built slices (disabled if empty)"`
	SliceDownloadParallel int    `name:"slice-download-parallel" default:"4" min:"1" help:"Number of parallel slice download workers"`
	SliceDownloadTimeout  int    `name:"slice-download-timeout" default:"30" min:"1" max:"153722867" help:"Slice download timeout in minutes"`

	Replay      bool `help:"DESTRUCTIVE: Erase all data and restart sync from block 2"`
	VerifyOnly  bool `name:"verify-only" help:"Deep validate all slices with CRC checks, then exit"`
	RepairSlice int  `name:"repair-slice" default:"-1" min:"-1" max:"4294967295" help:"Repair specific slice by rebuilding indexes from data.log; -1 repairs none"`
	RepairAll   bool `name:"repair-all" help:"Scan all slices and repair any with invalid indexes"`

	Preflight       bool   `help:"Check storage and the replacement writer's inputs without changing anything, print a JSON report, then exit"`
	PreflightTarget string `name:"preflight-target" help:"Mode --preflight checks the store for: 'plugin' or 'trace_api'"`
	SnapshotInfo    string `name:"snapshot-info" help:"Path to a file holding the JSON that 'spring-util snapshot info' prints for the snapshot the writer plugin starts from"`
	Recover         bool   `help:"Take both writer locks, truncate core storage and the ABI cache to the manifest, then exit"`
	ResetAfterBlock int    `name:"reset-after-block" default:"-1" min:"-1" max:"4294967295" help:"Remove every slice above block N, the last block of a slice, under a new manifest epoch, then exit; -1 resets nothing"`

	ChainID     string `name:"chain-id" help:"Chain ID (64 hex characters) recorded in the store binding and checked on every start"`
	ABIPath     string `name:"abi-source" help:"Path to ABI cache (default: {index-storage}/abis/)"`
	RebuildABIs bool   `name:"rebuild-abis" help:"Refused: repair the ABI cache with --reset-after-block and a replay from a snapshot"`
}

func (c *Config) ValidateTraceCleanup() error {
	if c.TraceCleanupMode == "" {
		return nil
	}

	if c.TraceCleanupMode != "delete" && c.TraceCleanupMode != "move" {
		return fmt.Errorf("invalid trace-cleanup-mode: '%s' (must be 'delete' or 'move')", c.TraceCleanupMode)
	}
	if c.TraceCleanupBlockDelay <= 0 || int64(c.TraceCleanupBlockDelay) > math.MaxUint32 {
		return fmt.Errorf("trace-cleanup-block-delay must be between 1 and %d when cleanup is enabled", uint32(math.MaxUint32))
	}

	switch c.TraceCleanupMode {
	case "delete":
		return nil

	case "move":
		if c.TraceCleanupArchivePath == "" {
			return fmt.Errorf("trace-cleanup-archive-path is required when trace-cleanup-mode=move")
		}
		if err := os.MkdirAll(c.TraceCleanupArchivePath, 0755); err != nil {
			return fmt.Errorf("cannot create archive directory %s: %w", c.TraceCleanupArchivePath, err)
		}
		archive, aerr := os.Stat(c.TraceCleanupArchivePath)
		traces, terr := os.Stat(c.TracePath)
		if aerr == nil && terr == nil && os.SameFile(archive, traces) {
			return fmt.Errorf("trace-cleanup-archive-path %s is the trace directory", c.TraceCleanupArchivePath)
		}
		return nil

	default:
		return fmt.Errorf("invalid trace-cleanup-mode: '%s' (must be 'delete' or 'move')", c.TraceCleanupMode)
	}
}

func (c *Config) IsTraceCleanupEnabled() bool {
	return c.TraceCleanupMode != "" && c.ValidateTraceCleanup() == nil
}

func (c *Config) GetLogInterval() time.Duration {
	d, _ := config.ParseDurationOrSeconds("log-interval", c.LogInterval)
	return d
}

func loadConfig(args []string) (*Config, error) {
	cfg := &Config{}
	if err := config.LoadWithOptions(cfg, args, &config.LoadOptions{
		ConfigFlag:    "config",
		DefaultConfig: "./config.ini",
		StrictINI:     true,
	}); err != nil {
		return nil, err
	}
	if _, err := config.ParseDurationOrSeconds("log-interval", cfg.LogInterval); err != nil {
		return nil, err
	}
	return cfg, nil
}

func optionLogCategories(cfg *Config) []string {
	var cats []string
	if cfg.Timing {
		cats = append(cats, "debug-timing")
	}
	if cfg.Profile {
		cats = append(cats, "profiler")
	}
	if cfg.LogSliceInterval > 0 {
		cats = append(cats, "slice")
	}
	return cats
}
