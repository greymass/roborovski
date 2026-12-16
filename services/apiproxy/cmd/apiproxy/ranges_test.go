package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const rangesRoute = "[route.a]\npath = /a\nbackend = http://127.0.0.1:1\n"

func loadRangesConfig(t *testing.T, line string) (*Config, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.ini")
	if err := os.WriteFile(path, []byte(line+"\n"+rangesRoute), 0600); err != nil {
		t.Fatal(err)
	}
	return loadConfig(path)
}

func TestConfigRefusesOutOfRangeValues(t *testing.T) {
	for _, tc := range []struct{ line, want string }{
		{"workers = 0", "invalid value for workers: 0 (must be at least 1)"},
		{"gogc = -1", "invalid value for gogc: -1 (must be at least 0)"},
		{"profile-interval = 0", "invalid value for profile-interval: 0"},
		{"global-rate-limit = 0", "invalid value for global-rate-limit: 0"},
		{"global-cache-duration = -1", "invalid value for global-cache-duration: -1"},
		{"global-timeout = 0", "invalid value for global-timeout: 0"},
		{"max-concurrent-requests = 0", "invalid value for max-concurrent-requests: 0"},
		{"circuit-breaker-threshold = 0", "invalid value for circuit-breaker-threshold: 0"},
		{"circuit-breaker-open-duration = 0", "invalid value for circuit-breaker-open-duration: 0"},
	} {
		t.Run(tc.line, func(t *testing.T) {
			_, err := loadRangesConfig(t, tc.line)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestConfigAcceptsDocumentedZeros(t *testing.T) {
	cfg, err := loadRangesConfig(t, "gogc = 0\nglobal-cache-duration = 0")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Routes[0].CacheDuration != 0 {
		t.Fatalf("route cache duration = %d, want 0", cfg.Routes[0].CacheDuration)
	}
}

func TestRouteBoundsWhenSpecified(t *testing.T) {
	for _, line := range []string{"timeout = 0", "rate-limit = 0", "timeout = 9223372032", "cache-duration = 9223372037", "rate-limit = 4611686018427387904"} {
		_, err := loadConfig(writeConfig(t, rangesRoute+line))
		if err == nil || !strings.Contains(err.Error(), strings.Fields(line)[0]) {
			t.Errorf("%s: %v", line, err)
		}
	}
	cfg, err := loadConfig(writeConfig(t, rangesRoute+"cache-duration = -1"))
	if err != nil || cfg.Routes[0].Timeout != 30 || cfg.Routes[0].RateLimit != 0 || cfg.Routes[0].CacheDuration != -1 {
		t.Fatalf("route defaults: %+v, %v", cfg, err)
	}
}
