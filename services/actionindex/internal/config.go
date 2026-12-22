package internal

type Config struct {
	// Storage paths
	ABISource     string `name:"abi-source" help:"Path to the ABI cache; actions are decoded only when history-source is a local store with a manifest"`
	HistorySource string `name:"history-source" required:"true" help:"Local coreindex directory or HTTP URL for queries. HTTP requires a stream:// sync-source."`
	IndexStorage  string `name:"index-storage" required:"true" default:"./actionindex.db" help:"Path to Pebble index database"`
	SyncSource    string `name:"sync-source" help:"Use stream:// for replay and live blocks or a local directory for bulk catch-up. Defaults to the local history-source."`

	// Database maintenance
	Inspect   bool `help:"Inspect Pebble database on disk and report format/version info, then exit"`
	Compact   bool `help:"Run full Pebble compaction on startup, then exit"`
	UpgradeDB bool `name:"upgrade-db" help:"Upgrade Pebble database format to latest version, then exit"`

	// Server
	HTTPListen    string `name:"http-listen" default:":9410" help:"HTTP API TCP address ('none' to disable)"`
	HTTPSocket    string `name:"http-socket" default:"./actionindex.sock" help:"HTTP API Unix socket ('none' to disable)"`
	MetricsListen string `name:"metrics-listen" default:"none" help:"Metrics endpoint address (e.g., 'localhost:9090' or '/path/to/metrics.sock')"`
	StreamListen  string `name:"stream-listen" default:"none" help:"Streaming TCP address for WebSocket clients ('none' to disable)"`
	StreamSocket  string `name:"stream-socket" default:"none" help:"Streaming address for binary protocol clients: a path ending in .sock is a Unix socket, anything else a TCP address ('none' to disable)"`
	ReadOnly      bool   `name:"read-only" help:"Serve queries without indexing; also turns both stream listeners off"`

	// Streaming
	StreamMaxClients        int `name:"stream-max-clients" default:"100" min:"1" help:"Maximum concurrent streaming clients across both stream listeners"`
	StreamHeartbeatInterval int `name:"stream-heartbeat" default:"30" min:"1" max:"59" help:"Streaming heartbeat interval in seconds"`
	StreamMaxCatchups       int `name:"stream-max-catchups" default:"4" min:"0" help:"Maximum concurrent catch-up phases (0 = unlimited)"`

	// Performance tuning
	BlockCacheSizeMB      int64 `name:"block-cache-size-mb" default:"2048" min:"0" max:"8796093022207" help:"Cache size in MB for parsed block data, used only with a local history-source; 0 turns the cache off"`
	BlockIndexCache       bool  `name:"blockindex-cache" default:"true" help:"Keep the block index in memory and load and save it at <index-storage>/blockindex.cache, used only with a local history-source"`
	LRUCacheSlices        int   `name:"lru-cache-slices" default:"20" min:"0" help:"Number of slice mmap handles to keep open, used only with a local history-source; 0 keeps every handle open"`
	Compactors            int   `default:"4" min:"1" help:"Number of concurrent Pebble compaction threads"`
	PebbleCacheSizeMB     int64 `name:"pebble-cache-size-mb" default:"2048" min:"64" max:"8796093022207" help:"Pebble block cache size in MB for index reads"`
	GOGC                  int   `name:"gogc" default:"20" min:"0" help:"Go GC target percentage. Lower = more frequent GC, more CPU for less memory usage. 0 leaves Go's own setting (the GOGC environment variable, or 100)."`
	SyncMemoryGB          int   `name:"sync-memory-gb" default:"32" min:"1" max:"1717986" help:"RAM budget for bulk sync in GB: half for parsed slices waiting to be indexed, a quarter for the commit buffer, a quarter for Pebble memtables. The block index, Pebble cache and block cache come on top."`
	MemTableSizeMB        int   `name:"memtable-size-mb" default:"0" min:"0" max:"2048" help:"Pebble memtable size in MB, 0 or 64 to 2048; 0 uses 256. Smaller = smoother flushes."`
	MemTableStopThreshold int   `name:"memtable-stop-threshold" default:"0" min:"0" help:"Max memtables before write stall, 0 or at least 4. 0 = auto (a quarter of sync-memory-gb / memtable-size, at least 4)."`
	Workers               int   `default:"16" min:"1" help:"CPU thread cap (GOMAXPROCS) and number of parallel sync workers"`

	// Data processing
	IgnoredActions  []string `name:"ignored-actions" help:"Actions to skip during sync: contract::action, contract, contract::* or *::action (e.g. eosio::onblock)"`
	FilterContracts []string `name:"filter-contracts" help:"Only index these contracts (allowlist). Empty = index all. Format: contract1,contract2"`
	OmitNullFields  bool     `name:"omit-null-fields" default:"true" help:"Remove null fields from decoded action data"`

	// Logging and debugging
	Debug           bool     `help:"Enable debug logging (all categories)"`
	DebugEndpoints  bool     `name:"debug-endpoints" help:"Enable debug API endpoints (/debug/*)"`
	LogFilter       []string `name:"log-filter" default:"startup,sync,http,pebble" help:"Log category filter (comma-separated)"`
	LogInterval     string   `name:"log-interval" default:"3" help:"Sync progress log interval in seconds, or a duration (500ms, 1s); 0 logs every block"`
	PprofPort       string   `name:"pprof-port" help:"Port for pprof debugging endpoint"`
	Profile         bool     `help:"Enable periodic CPU profiling"`
	ProfileInterval int      `name:"profile-interval" default:"60" min:"1" max:"9223372036" help:"Profile logging interval in seconds"`
	QueryTrace      bool     `name:"query-trace" help:"Enable query tracing to log index performance per request"`
	Timing          bool     `help:"Enable detailed timing output during sync"`
	LogFile         string   `name:"log-file" help:"Log output file path (logs to both stdout and file when set)"`
}
