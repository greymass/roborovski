package internal

import (
	"time"

	"github.com/greymass/roborovski/libraries/config"
)

type Config struct {
	ABIPath             string   `name:"abi-source" help:"Path to the ABI cache; actions are decoded only when history-source is a local store with a manifest"`
	BlockCacheMB        int      `name:"block-cache-size-mb" default:"2048" min:"0" max:"8796093022207" help:"Block cache size in MB, used only with a local history-source; 0 turns the cache off"`
	BulkBufferMB        int      `name:"bulk-buffer-mb" default:"3072" min:"1" max:"8796093022207" help:"Total memory in MB for the two bulk sync buffers, split evenly"`
	Debug               bool     `help:"Enable debug logging (all categories)"`
	GOGC                int      `name:"gogc" default:"100" min:"0" help:"Go GC target percentage; 0 leaves Go's own setting (the GOGC environment variable, or 100)"`
	HistorySource       string   `name:"history-source" required:"true" help:"Local coreindex directory or HTTP URL for queries. HTTP requires a stream:// sync-source."`
	SyncSource          string   `name:"sync-source" help:"Use stream:// for replay and live blocks. Omit to sync from local history slices in bulk and then poll."`
	IndexPath           string   `name:"index-storage" required:"true" default:"./txindex" help:"Path to transaction index directory"`
	HTTPListen          string   `name:"http-listen" default:":9430" help:"HTTP API TCP address ('none' to disable)"`
	HTTPSocket          string   `name:"http-socket" default:"./txindex.sock" help:"HTTP API Unix socket ('none' to disable)"`
	MetricsListen       string   `name:"metrics-listen" default:"none" help:"Metrics endpoint address (e.g., 'localhost:9090' or '/path/to/metrics.sock')"`
	LogFilter           []string `name:"log-filter" default:"startup,sync,http,timing,stats" help:"Log category filter (comma-separated)"`
	LogFile             string   `name:"log-file" help:"Log output file path (logs to both stdout and file when set)"`
	LogInterval         string   `name:"log-interval" default:"3" help:"Sync progress log interval in seconds, or a duration (500ms, 1s, 3s); 0 logs at every progress check"`
	LRUCacheSlices      int      `name:"lru-cache-slices" default:"20" min:"0" help:"Number of slice mmap handles to keep open, used only with a local history-source; 0 keeps every handle open"`
	MaxMappedPartitions int      `name:"max-mapped-partitions" default:"0" min:"0" max:"65536" help:"Number of index partitions kept mapped, unmapping the least recently read first; 0 keeps every partition mapped once read"`
	MergeIntervalMin    int      `name:"merge-interval" default:"60" min:"0" max:"153722867" help:"Merge interval in minutes; 0 checks after every block"`
	MergeThreshold      int      `name:"merge-threshold" default:"5000000" min:"1" help:"Merge threshold (number of transactions)"`
	PprofPort           string   `name:"pprof-port" help:"Port for pprof debugging endpoint"`
	Profile             bool     `help:"Enable periodic CPU profiling"`
	ProfileInterval     int      `name:"profile-interval" default:"60" min:"1" max:"9223372036" help:"Profile logging interval in seconds"`
	QueryTrace          bool     `name:"query-trace" help:"Enable query tracing to log index performance per request"`
	Timing              bool     `help:"Enable detailed timing output during sync"`
	Workers             int      `default:"16" min:"1" help:"CPU thread cap (GOMAXPROCS), number of parallel sync workers and number of partition writers"`
}

func (c *Config) MergeInterval() time.Duration {
	return time.Duration(c.MergeIntervalMin) * time.Minute
}

func (c *Config) GetLogInterval() time.Duration {
	d, err := config.ParseDurationOrSeconds("log-interval", c.LogInterval)
	if err != nil {
		return 3 * time.Second
	}
	return d
}
