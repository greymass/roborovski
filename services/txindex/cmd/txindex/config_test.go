package main

import (
	"os"
	"strings"
	"testing"
)

func TestSyncSources(t *testing.T) {
	t.Chdir(t.TempDir())
	const stream = "stream://core:9401"
	for _, tc := range []struct {
		history, sync, wantErr string
	}{
		{"/data/core", "", ""},
		{"/data/core", stream, ""},
		{"http://core", stream, ""},
		{"https://core", "stream:///tmp/core.sock", ""},
		{"http+unix:///tmp/core.sock", stream, ""},
		{stream, "", "set --sync-source for stream:// URLs"},
		{stream, stream, "set --sync-source for stream:// URLs"},
		{"http://core", "", "when --history-source is an HTTP URL"},
		{"https://core", "", "when --history-source is an HTTP URL"},
		{"http+unix:///tmp/core.sock", "", "when --history-source is an HTTP URL"},
		{"http://core", "http://core", "when --history-source is an HTTP URL"},
		{"http://core", "/data/core", "when --history-source is an HTTP URL"},
		{"http://core", "stream://", "when --history-source is an HTTP URL"},
		{"/data/core", "stream://", "set --sync-source=stream://"},
		{"/data/core", "http://core", "set --sync-source=stream://"},
		{"/data/core", "/data/replica", "set --sync-source=stream://"},
		{"ftp://core", stream, "--history-source"},
	} {
		t.Run(tc.history+"_"+tc.sync, func(t *testing.T) {
			_, err := loadConfig([]string{"--history-source=" + tc.history, "--sync-source=" + tc.sync})
			if tc.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %v, want %q", err, tc.wantErr)
			}
		})
	}
}

func TestHTTPHistoryRequiresStreamAfterOverrides(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.WriteFile("config.ini", []byte("history-source=http://core\nsync-source=stream://core:9401\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SyncSource != "stream://core:9401" {
		t.Fatalf("sync-source = %q", cfg.SyncSource)
	}
	if _, err := loadConfig([]string{"--sync-source="}); err == nil || !strings.Contains(err.Error(), "--sync-source") {
		t.Fatalf("clearing the stream should fail, got %v", err)
	}
}
