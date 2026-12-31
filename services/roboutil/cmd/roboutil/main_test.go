package main

import (
	"strings"
	"testing"

	"github.com/greymass/roborovski/services/coreindex/coresource"
)

func TestRestoreSummarySaysWhenToLeaveOutTheSnapshot(t *testing.T) {
	res := &coresource.RestoreResult{Head: 20000, SnapshotPath: "/s/a.bin", Snapshot: &coresource.SnapshotInfo{Block: 15000}}
	hint := "Leave --snapshot out if nodeos already has chain state"
	if got := restoreSummary(restoreConfig{IndexStorage: "/core"}, res); !strings.Contains(got, "nodeos with --snapshot /s/a.bin, coreindex") || strings.Contains(got, hint) {
		t.Errorf("summary of a first restore:\n%s", got)
	}
	res.KeptThrough = 10000
	if got := restoreSummary(restoreConfig{IndexStorage: "/core"}, res); !strings.Contains(got, "nodeos with --snapshot /s/a.bin, coreindex") || !strings.Contains(got, hint) {
		t.Errorf("summary of a restore onto a store with blocks:\n%s", got)
	}
	res.SnapshotPath, res.Snapshot = "", nil
	if got := restoreSummary(restoreConfig{IndexStorage: "/core"}, res); strings.Contains(got, "--snapshot") {
		t.Errorf("summary without a snapshot:\n%s", got)
	}
}

func TestRestoreSummarySaysHowNodeosStartsAfterAReplacedSlice(t *testing.T) {
	res := &coresource.RestoreResult{Head: 20000, KeptThrough: 20000, Downloaded: 1, KeptBuffer: true}
	cfg := restoreConfig{IndexStorage: "/core", ReplaceSlice: []string{"1"}}
	hint := "--replay-blockchain and --snapshot, on a snapshot at or below block 20000"
	if got := restoreSummary(cfg, res); strings.Contains(got, "snapshot") {
		t.Errorf("summary when nodeos kept its buffer:\n%s", got)
	}
	res.KeptBuffer = false
	if got := restoreSummary(cfg, res); !strings.Contains(got, hint) {
		t.Errorf("summary without a buffer:\n%s", got)
	}
}
