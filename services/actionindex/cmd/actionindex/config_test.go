package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSyncSources(t *testing.T) {
	t.Chdir(t.TempDir())
	const stream = "stream://core:9401"
	for _, tc := range []struct {
		history, sync string
		valid         bool
	}{
		{"/data/core", "", true},
		{"/data/core", stream, true},
		{"/data/core", "/data/replica", true},
		{"http://core", stream, true},
		{"https://core", "stream:///tmp/core.sock", true},
		{"http+unix:///tmp/core.sock", stream, true},
		{"http://core", "", false},
		{"https://core", "", false},
		{"http+unix:///tmp/core.sock", "", false},
		{"http://core", "http://core", false},
		{"https://core", "/data/core", false},
		{"https://core", "stream://", false},
		{"/data/core", "http://core", false},
		{stream, "", false},
	} {
		t.Run(tc.history+"_"+tc.sync, func(t *testing.T) {
			_, err := loadConfig([]string{"--history-source=" + tc.history, "--sync-source=" + tc.sync})
			if tc.valid {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "--sync-source") || !strings.Contains(err.Error(), "stream://") {
				t.Fatalf("expected guidance to set a stream:// --sync-source, got %v", err)
			}
		})
	}
}

func TestHTTPHistoryRequiresStreamAfterOverrides(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.WriteFile("config.ini", []byte("history-source=https://core\nsync-source=stream://core:9401\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig(nil); err != nil {
		t.Fatal(err)
	}
	if _, err := loadConfig([]string{"--sync-source="}); err == nil || !strings.Contains(err.Error(), "--sync-source") {
		t.Fatalf("clearing the stream should fail, got %v", err)
	}
}

func TestIgnoredActions(t *testing.T) {
	for _, entry := range []string{
		"alice@eosio.token::transfer", "alice@eosio.token::*", "alice@*::transfer",
		"alice@*::*", "alice@eosio.token", "alice@", "@eosio", "alice @ eosio :: onblock",
		"eosio::onblock", "eosio", "eosio::*", "*::onblock",
	} {
		t.Run(entry, func(t *testing.T) {
			for _, source := range []string{"flag", "ini"} {
				t.Run(source, func(t *testing.T) {
					args := []string{"--history-source=/tmp/core", "--ignored-actions=" + entry}
					if source == "ini" {
						path := filepath.Join(t.TempDir(), "config.ini")
						if err := os.WriteFile(path, []byte("history-source=/tmp/core\nignored-actions="+entry+"\n"), 0600); err != nil {
							t.Fatal(err)
						}
						args = []string{"--config", path}
					}
					_, err := loadConfig(args)
					if strings.Contains(entry, "@") {
						if err == nil || !strings.Contains(err.Error(), entry) {
							t.Fatalf("expected error naming %q, got %v", entry, err)
						}
					} else if err != nil {
						t.Fatal(err)
					}
				})
			}
		})
	}
}
