package main

import (
	"slices"
	"testing"
)

func TestLogFilter(t *testing.T) {
	for _, tc := range []struct {
		ini  string
		want []string
	}{
		{"", []string{"startup", "http", "proxy", "circuit"}},
		{"log-filter = startup,http\n", []string{"startup", "http"}},
	} {
		cfg, err := loadConfig(writeConfig(t, tc.ini+routesINI))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(cfg.LogFilter, tc.want) {
			t.Errorf("%q: log-filter = %v, want %v", tc.ini, cfg.LogFilter, tc.want)
		}
	}
}

func TestOptionLogCategories(t *testing.T) {
	for _, tc := range []struct {
		ini  string
		want []string
	}{
		{"", nil},
		{"profile = true\nlog-filter = startup\n", []string{"profiler"}},
	} {
		cfg, err := loadConfig(writeConfig(t, tc.ini+routesINI))
		if err != nil {
			t.Fatal(err)
		}
		if got := optionLogCategories(cfg); !slices.Equal(got, tc.want) {
			t.Errorf("%q: got %v, want %v", tc.ini, got, tc.want)
		}
	}
}
