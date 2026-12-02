package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

func writeStrides(t *testing.T, dir string, lo, hi, stride uint32) {
	t.Helper()
	for b := lo; b < hi; b += stride {
		span := fmt.Sprintf("%010d-%010d", b, b+stride)
		for _, p := range traceFilePrefixes {
			if err := os.WriteFile(filepath.Join(dir, p+span+".log"), []byte("x"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func listDir(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	sort.Strings(names)
	return names
}

func TestTraceCleanerDeletesStridesBelowDelay(t *testing.T) {
	dir := t.TempDir()
	writeStrides(t, dir, 0, 3000, 500)
	c := &traceCleaner{dir: dir, mode: "delete", stride: 500, delay: 1000}

	removed, err := c.clean(2000)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 6 {
		t.Errorf("removed %d files, want 6 (strides 0-500 and 500-1000)", removed)
	}
	got := listDir(t, dir)
	if len(got) != 12 || got[0] != "trace_0000001000-0000001500.log" {
		t.Errorf("left %v", got)
	}

	if removed, err = c.clean(2000); err != nil || removed != 0 {
		t.Errorf("second pass at the same head removed %d, err %v", removed, err)
	}
	if removed, err = c.clean(2499); err != nil || removed != 3 {
		t.Errorf("pass at 2499 removed %d, err %v; want stride 1000-1500", removed, err)
	}
}

func TestTraceCleanerWaitsForFirstFiles(t *testing.T) {
	dir := t.TempDir()
	c := &traceCleaner{dir: dir, mode: "delete", stride: 500, delay: 500}
	if removed, err := c.clean(5000); err != nil || removed != 0 {
		t.Fatalf("empty dir: removed %d, err %v", removed, err)
	}
	writeStrides(t, dir, 1000, 2000, 500)
	if removed, err := c.clean(2000); err != nil || removed != 3 {
		t.Errorf("removed %d, err %v; want stride 1000-1500", removed, err)
	}
}

func TestTraceCleanerKeepsAllBelowDelay(t *testing.T) {
	dir := t.TempDir()
	writeStrides(t, dir, 0, 1000, 500)
	c := &traceCleaner{dir: dir, mode: "delete", stride: 500, delay: 10000}
	if removed, err := c.clean(9000); err != nil || removed != 0 {
		t.Errorf("removed %d, err %v", removed, err)
	}
}

func TestTraceCleanerMovesToArchive(t *testing.T) {
	dir, archive := t.TempDir(), t.TempDir()
	writeStrides(t, dir, 0, 1000, 500)
	c := &traceCleaner{dir: dir, mode: "move", archive: archive, stride: 500, delay: 1}
	if removed, err := c.clean(500); err != nil || removed != 3 {
		t.Fatalf("removed %d, err %v", removed, err)
	}
	if got := listDir(t, archive); len(got) != 3 {
		t.Errorf("archive holds %v", got)
	}
	if got := listDir(t, dir); len(got) != 3 {
		t.Errorf("trace dir holds %v", got)
	}
}

func TestTraceCleanerDryRunLeavesFiles(t *testing.T) {
	dir := t.TempDir()
	writeStrides(t, dir, 0, 1000, 500)
	c := &traceCleaner{dir: dir, mode: "delete", stride: 500, delay: 1, dryRun: true}
	if removed, err := c.clean(999); err != nil || removed != 0 {
		t.Errorf("removed %d, err %v", removed, err)
	}
	if got := listDir(t, dir); len(got) != 6 {
		t.Errorf("dry run changed files: %v", got)
	}
}
