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
