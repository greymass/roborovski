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
	for _, entry := range cfg.IgnoredActions {
		if strings.Contains(entry, "@") {
			return nil, fmt.Errorf("ignored-actions entry %q uses an unsupported account filter", entry)
		}
	}
	return cfg, nil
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
