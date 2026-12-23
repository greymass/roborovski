package internal

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/corereader"
)

func writeCgroup(t *testing.T, rel string, limits map[string]string) (string, string) {
	t.Helper()
	root := t.TempDir()
	for dir, limit := range limits {
		path := filepath.Join(root, dir)
		if err := os.MkdirAll(path, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, "memory.max"), []byte(limit+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	proc := filepath.Join(t.TempDir(), "cgroup")
	if err := os.WriteFile(proc, []byte("0::"+rel+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return proc, root
}

func TestMemoryTotalSourcesInOrder(t *testing.T) {
	proc, root := writeCgroup(t, "/system.slice/run.scope", map[string]string{
		"system.slice":           "214748364800",
		"system.slice/run.scope": "max",
	})
	got, err := resolveMemoryTotal(96, "100GiB", 100*gib, proc, root)
	if err != nil || got.Bytes != 96*gib || got.Source != "memory-limit-gb" {
		t.Fatalf("setting: %+v %v", got, err)
	}
	got, err = resolveMemoryTotal(0, "100GiB", 100*gib, proc, root)
	if err != nil || got.Bytes != 100*gib || got.Source != "GOMEMLIMIT" {
		t.Fatalf("GOMEMLIMIT: %+v %v", got, err)
	}
	got, err = resolveMemoryTotal(0, "", math.MaxInt64, proc, root)
	if err != nil || got.Bytes != 214748364800/10*9 || got.Source != "cgroup memory.max" {
		t.Fatalf("cgroup: %+v %v", got, err)
	}
}

func TestMemoryTotalTakesSmallestCgroupLimit(t *testing.T) {
	proc, root := writeCgroup(t, "/a/b", map[string]string{"a": "2000", "a/b": "1000", ".": "500"})
	got, err := resolveMemoryTotal(0, "", math.MaxInt64, proc, root)
	if err != nil || got.Bytes != 450 {
		t.Fatalf("got %+v %v, want 0.9 of the root's 500", got, err)
	}
}

func TestMemoryTotalMissingNamesEverySource(t *testing.T) {
	proc, root := writeCgroup(t, "/user.slice", map[string]string{"user.slice": "max"})
	_, err := resolveMemoryTotal(0, "", math.MaxInt64, proc, root)
	if err == nil {
		t.Fatal("no error without a total")
	}
	for _, want := range []string{"memory-limit-gb", "GOMEMLIMIT", "memory.max", MemoryGuideURL} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not name %q", err, want)
		}
	}
}

func TestPlanMemtables(t *testing.T) {
	if p := PlanMemtables(96*gib, 256, 0); p.StopThreshold != 48 || p.Bytes() != 12*gib {
		t.Fatalf("96 GiB: %+v", p)
	}
	if p := PlanMemtables(4*gib, 256, 0); p.StopThreshold != 4 {
		t.Fatalf("small total keeps four memtables: %+v", p)
	}
	if p := PlanMemtables(96*gib, 256, 10); p.StopThreshold != 10 {
		t.Fatalf("explicit threshold: %+v", p)
	}
}

func TestDivideMemoryTwoToOneAfterFixedParts(t *testing.T) {
	total := MemoryTotal{Bytes: 96 * gib, Source: "memory-limit-gb"}
	fixed := FixedMemory{LiveHeap: 20 * gib, PebbleCache: 2 * gib, BlockCache: 2 * gib}
	d := DivideMemory(total, PlanMemtables(total.Bytes, 256, 0), fixed)
	usable := total.Bytes / 5 * 4
	if d.Memtables != 12*gib || d.Headroom != total.Bytes-usable {
		t.Fatalf("division %+v", d)
	}
	rest := usable - 12*gib - 24*gib
	if d.Slices != rest/3*2 || d.Commit != rest/3 {
		t.Fatalf("slices %d commit %d, want %d and %d", d.Slices, d.Commit, rest/3*2, rest/3)
	}
	if d.CommitEntries() != int(d.Commit/bulkEntryBytes) || d.CommitBlocks() < 10000 {
		t.Fatalf("commit entries %d blocks %d", d.CommitEntries(), d.CommitBlocks())
	}
}

func TestSliceFloorNamesSmallestTotal(t *testing.T) {
	fixed := FixedMemory{LiveHeap: 21 * gib, PebbleCache: 2 * gib, BlockCache: 2 * gib}
	largest := corereader.SliceCost{
		Slice:   corereader.SliceInfo{StartBlock: 107990001, MaxBlock: 108000000},
		Actions: 36_000_000,
		Bytes:   36_000_000 * 320,
	}
	small := DivideMemory(MemoryTotal{Bytes: 32 * gib, Source: "memory-limit-gb"}, PlanMemtables(32*gib, 256, 0), fixed)
	err := small.CheckSliceFloor(largest, 256, 0)
	if err == nil {
		t.Fatal("32 GiB passed the floor")
	}
	smallest := SmallestMemoryTotal(fixed, largest.Bytes, 256, 0)
	for _, want := range []string{"blocks 107990001 to 108000000", "36000000 actions", "smallest total that works is"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q lacks %q", err, want)
		}
	}
	fits := DivideMemory(MemoryTotal{Bytes: smallest}, PlanMemtables(smallest, 256, 0), fixed)
	under := DivideMemory(MemoryTotal{Bytes: smallest - gib}, PlanMemtables(smallest-gib, 256, 0), fixed)
	if fits.CheckSliceFloor(largest, 256, 0) != nil || under.Slices >= largest.Bytes {
		t.Fatalf("smallest total %d GiB is not the smallest that fits", smallest/gib)
	}
	if smallest < 55*gib || smallest > 70*gib {
		t.Fatalf("smallest total %d GiB, want near 63", smallest/gib)
	}
}

func TestSliceFloorRefusesEmptySliceShare(t *testing.T) {
	fixed := FixedMemory{LiveHeap: 40 * gib}
	d := DivideMemory(MemoryTotal{Bytes: 32 * gib}, PlanMemtables(32*gib, 256, 0), fixed)
	if d.Slices != 0 || d.CheckSliceFloor(corereader.SliceCost{}, 256, 0) == nil {
		t.Fatalf("a total under the fixed parts passed: %+v", d)
	}
}
