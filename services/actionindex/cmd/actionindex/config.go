package main

import (
	"fmt"
	"strings"

	"github.com/greymass/roborovski/libraries/config"
	"github.com/greymass/roborovski/services/actionindex/internal"
)

func loadConfig(args []string) (*internal.Config, error) {
	cfg := &internal.Config{}
	if err := config.LoadWithOptions(cfg, args, &config.LoadOptions{
		ConfigFlag:    "config",
		DefaultConfig: "./config.ini",
		StrictINI:     true,
	}); err != nil {
		return nil, err
	}
	if strings.HasPrefix(cfg.HistorySource, "stream://") {
		return nil, fmt.Errorf("use a local path or HTTP URL for --history-source and set --sync-source for stream:// URLs")
	}
	address, stream := strings.CutPrefix(cfg.SyncSource, "stream://")
	if isHTTPSource(cfg.HistorySource) && (!stream || address == "") {
		return nil, fmt.Errorf("set --sync-source=stream://host:port when --history-source is an HTTP URL")
	}
	if isHTTPSource(cfg.SyncSource) || (stream && address == "") {
		return nil, fmt.Errorf("set --sync-source=stream://host:port or use a local slice directory for --sync-source")
	}
	for _, entry := range cfg.IgnoredActions {
		if strings.Contains(entry, "@") {
			return nil, fmt.Errorf("ignored-actions entry %q uses an unsupported account filter", entry)
		}
	}
	if cfg.MemTableSizeMB > 0 && cfg.MemTableSizeMB < 64 {
		return nil, fmt.Errorf("invalid value for memtable-size-mb: %d (must be 0 or from 64 to 2048)", cfg.MemTableSizeMB)
	}
	if cfg.MemTableStopThreshold > 0 && cfg.MemTableStopThreshold < 4 {
		return nil, fmt.Errorf("invalid value for memtable-stop-threshold: %d (must be 0 or at least 4)", cfg.MemTableStopThreshold)
	}
	if _, err := config.ParseDurationOrSeconds("log-interval", cfg.LogInterval); err != nil {
		return nil, err
	}
	return cfg, nil
}

func isHTTPSource(source string) bool {
	return strings.HasPrefix(source, "http://") || strings.HasPrefix(source, "https://") || strings.HasPrefix(source, "http+unix://")
}

func optionLogCategories(cfg *internal.Config) []string {
	var cats []string
	if cfg.Timing {
		cats = append(cats, "debug-timing", "debug-chunks")
	}
	if cfg.QueryTrace {
		cats = append(cats, "debug-query", "debug-perf", "debug-stream", "stream")
	}
	if cfg.Profile {
		cats = append(cats, "profiler")
	}
	return cats
}
