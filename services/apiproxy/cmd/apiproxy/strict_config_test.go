package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestConfigRejectsUnknownINI(t *testing.T) {
	for _, key := range []string{"query-trace", "use-cloudflare-headers", "require-cloudflare-source", "circuit-breaker-max-requests", "circuit-breaker-timeout", "listen", "misspelled-option"} {
		t.Run(key, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.ini")
			if err := os.WriteFile(path, []byte(""+key+"=true\n"), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := loadConfig(path)
			if err == nil || !strings.Contains(err.Error(), "unknown configuration key") || !strings.Contains(err.Error(), key) {
				t.Fatalf("expected unknown key %q, got %v", key, err)
			}
		})
	}
}

func TestConfigRejectsUnknownAutomaticINI(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.WriteFile("config.ini", []byte("unknown-option=true\n"), 0600); err != nil {
		t.Fatal(err)
	}

	oldArgs := os.Args
	os.Args = []string{"apiproxy"}
	defer func() { os.Args = oldArgs }()

	_, err := loadConfig("")
	if err == nil || !strings.Contains(err.Error(), "unknown-option") {
		t.Fatalf("expected unknown key error, got %v", err)
	}
}
