package main

import (
	"strings"
	"testing"
)

func TestConfigRefusesOutOfRangeValues(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, tc := range []struct{ arg, want string }{
		{"--flush-interval=0", "invalid value for flush-interval: 0 (must be from 1 to 4294967295)"},
		{"--workers=0", "invalid value for workers: 0 (must be from 1 to 4294967295)"},
		{"--stride=0", "invalid value for stride: 0"},
		{"--slice-size=0", "invalid value for slice-size: 0"},
		{"--max-cached-slices=0", "invalid value for max-cached-slices: 0"},
		{"--prefetchers=0", "invalid value for prefetchers: 0"},
		{"--stream-max-clients=0", "invalid value for stream-max-clients: 0"},
		{"--index-storage=", "missing required config: index-storage"},
		{"--flush-interval=4294967296", "invalid value for flush-interval: 4294967296"},
		{"--reset-after-block=4294977296", "invalid value for reset-after-block: 4294977296"},
		{"--trace-cleanup-block-delay=4294967296", "invalid value for trace-cleanup-block-delay: 4294967296"},
		{"--slice-download-timeout=153722868", "invalid value for slice-download-timeout: 153722868"},
		{"--profile-interval=9223372037", "invalid value for profile-interval: 9223372037"},
		{"--profile-interval=0", "invalid value for profile-interval: 0"},
		{"--slice-download-parallel=0", "invalid value for slice-download-parallel: 0"},
		{"--slice-download-timeout=0", "invalid value for slice-download-timeout: 0"},
		{"--zstd-level=0", "invalid value for zstd-level: 0 (must be from 1 to 22)"},
		{"--zstd-level=23", "invalid value for zstd-level: 23 (must be from 1 to 22)"},
		{"--gogc=-1", "invalid value for gogc: -1 (must be at least 0)"},
		{"--log-slice-interval=-1", "invalid value for log-slice-interval: -1"},
		{"--start-block=-1", "invalid value for start-block: -1"},
		{"--repair-slice=-2", "invalid value for repair-slice: -2 (must be from -1 to 4294967295)"},
		{"--reset-after-block=-2", "invalid value for reset-after-block: -2 (must be from -1 to 4294967295)"},
		{"--log-interval=soon", `invalid value for log-interval: "soon"`},
		{"--log-interval=-1s", "invalid value for log-interval: -1s (must be at least 0)"},
	} {
		t.Run(tc.arg, func(t *testing.T) {
			_, err := loadConfig([]string{tc.arg})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestConfigAcceptsDocumentedZeros(t *testing.T) {
	t.Chdir(t.TempDir())
	cfg, err := loadConfig([]string{"--gogc=0", "--log-slice-interval=0", "--start-block=0", "--log-interval=0", "--repair-slice=-1", "--reset-after-block=-1"})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GetLogInterval() != 0 {
		t.Fatalf("log interval = %v, want 0", cfg.GetLogInterval())
	}
}
