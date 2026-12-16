package main

import (
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/config"
)

func TestRemovedFlags(t *testing.T) {
	for _, key := range []string{"query-trace", "use-cloudflare-headers", "require-cloudflare-source", "circuit-breaker-max-requests", "circuit-breaker-timeout"} {
		t.Run(key, func(t *testing.T) {
			err := config.LoadWithOptions(&Config{}, []string{"--" + key}, &config.LoadOptions{ConfigFlag: "config", SkipAutoConfig: true})
			if err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("expected error naming %s, got %v", key, err)
			}
		})
	}
}
