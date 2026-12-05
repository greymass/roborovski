package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConfigRejectsUnknownINI(t *testing.T) {
	for _, key := range []string{"query-trace", "repair", "index-path", "path", "abi-path", "misspelled-option"} {
		t.Run(key, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.ini")
			if err := os.WriteFile(path, []byte(""+key+"=true\n"), 0600); err != nil {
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
