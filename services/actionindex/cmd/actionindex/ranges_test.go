package main

import (
	"strings"
	"testing"
)

func TestConfigRefusesOutOfRangeValues(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, tc := range []struct{ arg, want string }{
		{"--stream-heartbeat=0", "invalid value for stream-heartbeat: 0 (must be from 1 to 59)"},
		{"--stream-heartbeat=60", "invalid value for stream-heartbeat: 60 (must be from 1 to 59)"},
		{"--workers=0", "invalid value for workers: 0 (must be at least 1)"},
		{"--stream-max-clients=0", "invalid value for stream-max-clients: 0"},
		{"--stream-max-catchups=-1", "invalid value for stream-max-catchups: -1"},
		{"--block-cache-size-mb=-1", "invalid value for block-cache-size-mb: -1"},
		{"--lru-cache-slices=-1", "invalid value for lru-cache-slices: -1"},
		{"--compactors=0", "invalid value for compactors: 0"},
		{"--pebble-cache-size-mb=63", "invalid value for pebble-cache-size-mb: 63 (must be from 64 to 8796093022207)"},
		{"--gogc=-1", "invalid value for gogc: -1"},
		{"--memory-limit-gb=-1", "invalid value for memory-limit-gb: -1"},
		{"--memtable-size-mb=32", "invalid value for memtable-size-mb: 32 (must be 0 or from 64 to 2048)"},
		{"--memtable-size-mb=4096", "invalid value for memtable-size-mb: 4096 (must be from 0 to 2048)"},
		{"--memtable-stop-threshold=3", "invalid value for memtable-stop-threshold: 3 (must be 0 or at least 4)"},
		{"--index-storage=", "missing required config: index-storage"},
		{"--memory-limit-gb=8589934592", "invalid value for memory-limit-gb: 8589934592"},
		{"--block-cache-size-mb=8796093022208", "invalid value for block-cache-size-mb: 8796093022208"},
		{"--profile-interval=9223372037", "invalid value for profile-interval: 9223372037"},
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
	_, err := loadConfig([]string{
		"--history-source=/tmp/x", "--stream-heartbeat=59", "--stream-max-catchups=0", "--block-cache-size-mb=0",
		"--lru-cache-slices=0", "--gogc=0", "--memtable-size-mb=0", "--memtable-stop-threshold=0", "--log-interval=0", "--memory-limit-gb=0",
	})
	if err != nil {
		t.Fatal(err)
	}
}
