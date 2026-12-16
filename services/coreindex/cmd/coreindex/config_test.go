package main

import (
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/config"
)

func TestRemovedFlags(t *testing.T) {
	for _, key := range []string{"query-trace", "repair", "slice-size"} {
		t.Run(key, func(t *testing.T) {
			err := config.LoadWithOptions(&Config{}, []string{"--" + key}, &config.LoadOptions{ConfigFlag: "config", SkipAutoConfig: true})
			if err == nil || !strings.Contains(err.Error(), "flag provided but not defined: -"+key) {
				t.Fatalf("expected unknown flag %s, got %v", key, err)
			}
		})
	}
}
