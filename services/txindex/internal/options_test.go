package internal

import (
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/config"
)

func TestRemovedFlags(t *testing.T) {
	for _, key := range []string{"compactors", "read-only", "skip-onblock"} {
		t.Run(key, func(t *testing.T) {
			err := config.LoadWithOptions(&Config{}, []string{"--history-source=/tmp/core", "--" + key + "=1"}, &config.LoadOptions{ConfigFlag: "config", SkipAutoConfig: true})
			if err == nil || !strings.Contains(err.Error(), key) {
				t.Fatalf("expected error naming %s, got %v", key, err)
			}
		})
	}
}
