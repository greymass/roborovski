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
		{nil, nil},
		{[]string{"--timing"}, []string{"debug-timing", "debug-chunks"}},
		{[]string{"--query-trace"}, []string{"debug-query", "debug-perf", "debug-stream", "stream"}},
		{[]string{"--profile", "--log-filter=startup"}, []string{"profiler"}},
	} {
		t.Chdir(t.TempDir())
		cfg, err := loadConfig(append([]string{"--history-source=/tmp/core"}, tc.args...))
		if err != nil {
			t.Fatal(err)
		}
		if got := optionLogCategories(cfg); !slices.Equal(got, tc.want) {
			t.Errorf("%v: got %v, want %v", tc.args, got, tc.want)
		}
	}
}
