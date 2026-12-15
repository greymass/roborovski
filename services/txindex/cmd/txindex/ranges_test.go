package main

import (
	"strings"
	"testing"
)

func TestConfigRefusesOutOfRangeValues(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, tc := range []struct{ arg, want string }{
		{"--workers=0", "invalid value for workers: 0 (must be at least 1)"},
		{"--bulk-buffer-mb=0", "invalid value for bulk-buffer-mb: 0"},
		{"--block-cache-size-mb=-1", "invalid value for block-cache-size-mb: -1"},
		{"--lru-cache-slices=-1", "invalid value for lru-cache-slices: -1"},
		{"--merge-interval=-1", "invalid value for merge-interval: -1"},
		{"--merge-threshold=0", "invalid value for merge-threshold: 0"},
		{"--gogc=-1", "invalid value for gogc: -1"},
		{"--profile-interval=0", "invalid value for profile-interval: 0"},
		{"--log-interval=soon", `invalid value for log-interval: "soon"`},
	} {
		t.Run(tc.arg, func(t *testing.T) {
			_, err := loadConfig([]string{"--history-source=/tmp/x", tc.arg})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestConfigAcceptsDocumentedZeros(t *testing.T) {
	t.Chdir(t.TempDir())
	cfg, err := loadConfig([]string{
		"--history-source=/tmp/x", "--block-cache-size-mb=0", "--lru-cache-slices=0", "--merge-interval=0", "--gogc=0", "--log-interval=0",
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GetLogInterval() != 0 {
		t.Fatalf("log interval = %v, want 0", cfg.GetLogInterval())
	}
}
