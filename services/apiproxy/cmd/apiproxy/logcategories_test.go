package main

import (
	"slices"
	"testing"
)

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
