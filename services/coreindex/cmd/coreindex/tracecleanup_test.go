package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func writeStrides(t *testing.T, dir string, lo, hi, stride uint32) {
	t.Helper()
	for b := lo; b < hi; b += stride {
		for _, name := range traceStrideFiles(fmt.Sprintf("%010d-%010d", b, b+stride)) {
			if strings.HasSuffix(name, ".clog") {
				continue
			}
			if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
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

func TestTraceCleanerRemovesCompressedTraces(t *testing.T) {
	dir := t.TempDir()
	writeStrides(t, dir, 0, 1000, 500)
	if err := os.Rename(filepath.Join(dir, "trace_0000000000-0000000500.log"), filepath.Join(dir, "trace_0000000000-0000000500.clog")); err != nil {
		t.Fatal(err)
	}
	c := &traceCleaner{dir: dir, mode: "delete", stride: 500, delay: 1}
	if removed, err := c.clean(500); err != nil || removed != 3 {
		t.Fatalf("removed %d, err %v", removed, err)
	}
	if got := listDir(t, dir); len(got) != 3 || got[0] != "trace_0000000500-0000001000.log" {
		t.Errorf("left %v", got)
	}
}

func TestTraceCleanerMoveRefusesToOverwriteArchive(t *testing.T) {
	dir, archive := t.TempDir(), t.TempDir()
	writeStrides(t, dir, 0, 500, 500)
	kept := filepath.Join(archive, "trace_trx_id_0000000000-0000000500.log")
	if err := os.WriteFile(kept, []byte("archived"), 0o644); err != nil {
		t.Fatal(err)
	}
	c := &traceCleaner{dir: dir, mode: "move", archive: archive, stride: 500, delay: 1}
	if removed, err := c.clean(500); err == nil || removed != 0 {
		t.Fatalf("removed %d, err %v; want a collision error", removed, err)
	}
	if got := listDir(t, dir); len(got) != 3 {
		t.Errorf("trace dir holds %v, want the whole stride kept", got)
	}
	if b, _ := os.ReadFile(kept); string(b) != "archived" {
		t.Errorf("archived file overwritten: %q", b)
	}
}

func TestTraceCleanerMoveResumesPartlyMovedStride(t *testing.T) {
	dir, archive := t.TempDir(), t.TempDir()
	writeStrides(t, dir, 0, 1000, 500)
	name := "trace_0000000000-0000000500.log"
	if err := os.Rename(filepath.Join(dir, name), filepath.Join(archive, name)); err != nil {
		t.Fatal(err)
	}
	c := &traceCleaner{dir: dir, mode: "move", archive: archive, stride: 500, delay: 1}
	if removed, err := c.clean(500); err != nil || removed != 2 {
		t.Fatalf("removed %d, err %v", removed, err)
	}
	if got := listDir(t, archive); len(got) != 3 {
		t.Errorf("archive holds %v", got)
	}
}

func TestTraceCleanerMoveKeepsFilesWhenArchiveIsGone(t *testing.T) {
	dir := t.TempDir()
	archive := filepath.Join(t.TempDir(), "gone")
	writeStrides(t, dir, 0, 1000, 500)
	c := &traceCleaner{dir: dir, mode: "move", archive: archive, stride: 500, delay: 1}
	if _, err := c.clean(500); err == nil {
		t.Fatal("want an error when the archive directory is missing")
	}
	if got := listDir(t, dir); len(got) != 6 {
		t.Errorf("trace dir holds %v", got)
	}
	if c.next != 0 {
		t.Errorf("cursor advanced to %d past files still on disk", c.next)
	}
}

func TestCopyFileSynced(t *testing.T) {
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "a"), filepath.Join(dir, "b")
	if err := os.WriteFile(src, []byte("trace"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := copyFileSynced(src, dst); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(dst); string(b) != "trace" {
		t.Errorf("copy holds %q", b)
	}
}
