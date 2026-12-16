package main

import (
	"github.com/greymass/roborovski/libraries/config"
	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/greymass/roborovski/services/txindex/internal"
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
	if err := corereader.ValidateIndexSources(cfg.HistorySource, cfg.SyncSource, false); err != nil {
		return nil, err
	}
	if _, err := config.ParseDurationOrSeconds("log-interval", cfg.LogInterval); err != nil {
		return nil, err
	}
	return cfg, nil
}

func optionLogCategories(cfg *internal.Config) []string {
	var cats []string
	if cfg.Timing {
		cats = append(cats, "debug-timing")
	}
	if cfg.QueryTrace {
		cats = append(cats, "debug-query")
	}
	if cfg.Profile {
		cats = append(cats, "profiler")
	}
	return cats
}
