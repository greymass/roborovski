package main

import (
	"strings"
	"testing"
	"time"
)

func TestValidateOptions(t *testing.T) {
	if err := validateOptions(4, 1000, 0); err != nil {
		t.Fatalf("defaults refused: %v", err)
	}
	for _, tc := range []struct {
		workers, batch, max int
		want                string
	}{
		{0, 1000, 0, "invalid value for workers: 0 (must be at least 1)"},
		{-1, 1000, 0, "invalid value for workers: -1 (must be at least 1)"},
		{4, 0, 0, "invalid value for batch-size: 0 (must be at least 1)"},
		{4, 1000, -1, "invalid value for max-blocks: -1 (must be at least 0)"},
	} {
		if err := validateOptions(tc.workers, tc.batch, tc.max); err == nil || err.Error() != tc.want {
			t.Errorf("%+v: error = %v, want %q", tc, err, tc.want)
		}
	}
}

func TestValidateProbeOptions(t *testing.T) {
	ok := func() (time.Duration, time.Duration, time.Duration, time.Duration, time.Duration, time.Duration, int) {
		return 0, 50 * time.Millisecond, time.Second, time.Minute, 5 * time.Second, 0, 100
	}
	if err := validateProbeOptions(ok()); err != nil {
		t.Fatalf("documented zeros refused: %v", err)
	}
	d, poll, late, missing, behind, grace, min := ok()
	err := validateProbeOptions(d, 0, late, missing, behind, grace, 0)
	if err == nil || !strings.Contains(err.Error(), "invalid value for poll-interval: 0s (must be at least 1ms)") ||
		!strings.Contains(err.Error(), "invalid value for min-observations: 0 (must be at least 1)") {
		t.Errorf("error = %v", err)
	}
	if err := validateProbeOptions(-time.Second, poll, late, missing, behind, grace, min); err == nil || !strings.Contains(err.Error(), "invalid value for duration: -1s") {
		t.Errorf("negative duration: error = %v", err)
	}
	if err := validateProbeOptions(d, poll, 0, missing, behind, grace, min); err == nil || !strings.Contains(err.Error(), "late-after") {
		t.Errorf("zero late-after: error = %v", err)
	}
}

func TestBlockRange(t *testing.T) {
	if err := checkBlock("start-block", 4294967295); err != nil {
		t.Fatal(err)
	}
	if err := checkBlock("end-block", 4294967296); err == nil || !strings.Contains(err.Error(), "end-block") {
		t.Fatalf("end-block overflow: %v", err)
	}
	if err := validateOptions(1, 1, 4294967296); err == nil || !strings.Contains(err.Error(), "max-blocks") {
		t.Fatalf("max-blocks overflow: %v", err)
	}
}
