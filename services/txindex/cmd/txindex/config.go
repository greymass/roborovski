package main

import (
	"github.com/greymass/roborovski/libraries/config"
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
	return cfg, nil
}
