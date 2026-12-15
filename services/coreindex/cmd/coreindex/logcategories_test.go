package main

import (
	"slices"
	"testing"
)

func TestOptionLogCategories(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want []string
	}{
		{nil, []string{"slice"}},
		{[]string{"--log-slice-interval=0"}, nil},
		{[]string{"--timing", "--log-slice-interval=0"}, []string{"debug-timing"}},
		{[]string{"--profile", "--log-filter=startup"}, []string{"profiler", "slice"}},
		{[]string{"--timing", "--profile", "--log-slice-interval=5"}, []string{"debug-timing", "profiler", "slice"}},
	} {
		t.Chdir(t.TempDir())
		cfg, err := loadConfig(tc.args)
		if err != nil {
			t.Fatal(err)
		}
		if got := optionLogCategories(cfg); !slices.Equal(got, tc.want) {
			t.Errorf("%v: got %v, want %v", tc.args, got, tc.want)
		}
	}
}
