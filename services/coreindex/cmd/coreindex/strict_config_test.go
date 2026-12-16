package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConfigRejectsUnknownINI(t *testing.T) {
	for _, key := range []string{"query-trace", "repair", "slice-size", "index-path", "path", "abi-path", "misspelled-option"} {
		t.Run(key, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.ini")
			if err := os.WriteFile(path, []byte(key+"=10000\n"), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := loadConfig([]string{"--config", path})
			if err == nil || !strings.Contains(err.Error(), "unknown configuration key") || !strings.Contains(err.Error(), key) {
				t.Fatalf("expected unknown key %q, got %v", key, err)
			}
		})
	}
}

func TestConfigExamples(t *testing.T) {
	for _, name := range []string{"coreindex-read-only.conf", "coreindex-trace.conf"} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join("..", "..", "..", "..", "docs", "direct-ingestion", "examples", name)
			if _, err := loadConfig([]string{"--config", path}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestConfigRejectsUnknownAutomaticINI(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.WriteFile("config.ini", []byte("unknown-option=true\n"), 0600); err != nil {
		t.Fatal(err)
	}

	_, err := loadConfig(nil)
	if err == nil || !strings.Contains(err.Error(), "unknown-option") {
		t.Fatalf("expected unknown key error, got %v", err)
	}
}

func TestRejectUnsafeStorageOptions(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, tc := range []struct {
		ini  string
		args []string
		key  string
	}{
		{"index-storage=store\n", []string{"--index-storage=", "--replay"}, "index-storage"},
		{"reset-after-block=4294977296\n", nil, "reset-after-block"},
		{"flush-interval=4294967296\n", nil, "flush-interval"},
	} {
		if err := os.WriteFile("config.ini", []byte(tc.ini), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := loadConfig(tc.args); err == nil || !strings.Contains(err.Error(), tc.key) {
			t.Fatalf("expected refusal naming %s, got %v", tc.key, err)
		}
	}
}
