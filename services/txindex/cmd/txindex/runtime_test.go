package main

import (
	"runtime"
	"runtime/debug"
	"testing"

	"github.com/greymass/roborovski/libraries/config"
	"github.com/greymass/roborovski/services/txindex/internal"
)

func TestConfigureRuntimeGC(t *testing.T) {
	old := debug.SetGCPercent(100)
	defer debug.SetGCPercent(old)
	workers := runtime.GOMAXPROCS(0)
	defer runtime.GOMAXPROCS(workers)
	for _, tc := range []struct {
		name string
		args []string
		want int
	}{
		{"default", nil, 100},
		{"positive", []string{"--gogc=45"}, 45},
		{"zero", []string{"--gogc=0"}, 73},
		{"negative", []string{"--gogc=-1"}, 73},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &internal.Config{}
			args := append([]string{"--history-source=/tmp/core"}, tc.args...)

			if err := config.LoadWithOptions(cfg, args, &config.LoadOptions{ConfigFlag: "config", SkipAutoConfig: true}); err != nil {
				t.Fatal(err)
			}
			debug.SetGCPercent(73)
			configureRuntime(cfg)
			if got := debug.SetGCPercent(73); got != tc.want {
				t.Fatalf("GC percent = %d, want %d", got, tc.want)
			}
		})
	}
}
