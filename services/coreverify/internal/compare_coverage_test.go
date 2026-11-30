package internal

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func keepBlocks(t *testing.T, store, slice string, keep func(uint32) bool) {
	t.Helper()
	path := filepath.Join(store, slice, "blocks.index")
	idx, err := LoadBlockIndex(path)
	if err != nil {
		t.Fatal(err)
	}
	var kept []BlockIndexEntry
	for _, e := range idx.GetAllEntries() {
		if keep(e.BlockNum) {
			kept = append(kept, e)
		}
	}
	index := binary.LittleEndian.AppendUint32(nil, uint32(len(kept)))
	for _, e := range kept {
		index = binary.LittleEndian.AppendUint32(index, e.BlockNum)
		index = binary.LittleEndian.AppendUint64(index, e.Offset)
		index = binary.LittleEndian.AppendUint32(index, e.Size)
		index = binary.LittleEndian.AppendUint64(index, e.GlobMin)
		index = binary.LittleEndian.AppendUint64(index, e.GlobMax)
	}
	if err := os.WriteFile(path, index, 0644); err != nil {
		t.Fatal(err)
	}
}

func (f fixture) compareErr(start, end uint32) (*CompareReport, error) {
	return NewComparer(CompareConfig{
		StorePath: f.storeA, ComparePath: f.storeB, StartBlock: start, EndBlock: end,
		Workers: 4, BatchSize: 500, OutputJSON: true,
	}).Compare()
}

func TestCompareRejectsRangeBeyondBothStores(t *testing.T) {
	f := newFixture(t, baseABIs, baseABIs)
	for _, r := range [][2]uint32{{40001, 50000}, {1, 1}} {
		if report, err := f.compareErr(r[0], r[1]); err == nil {
			t.Errorf("blocks %d-%d: want an error, got status %s with %d blocks compared", r[0], r[1], report.Status, report.BlocksCompared)
		}
	}
}

func TestCompareFailsOnBlockMissingFromBothStores(t *testing.T) {
	f := newFixture(t, baseABIs, baseABIs)
	for _, store := range []string{f.storeA, f.storeB} {
		keepBlocks(t, store, "history_0000000001-0000010000", func(bn uint32) bool { return bn != 500 })
	}

	report := f.compare(t, 499, 501)
	if report.Status != "failed" || report.Differences[DiffCoverageHole] != 1 || report.TotalDifferences != 1 {
		t.Fatalf("want one COVERAGE_HOLE, got %s with %v: %+v", report.Status, report.Differences, report.Issues)
	}
	if report.Issues[0].BlockNum != 500 {
		t.Errorf("hole reported at block %d, want 500", report.Issues[0].BlockNum)
	}
	if report.BlocksRequested != 3 || report.BlocksPresentStore != 2 || report.BlocksPresentCompare != 2 || report.BlocksCompared != 2 {
		t.Errorf("requested %d, present %d and %d, compared %d; want 3, 2, 2, 2", report.BlocksRequested, report.BlocksPresentStore, report.BlocksPresentCompare, report.BlocksCompared)
	}
}

func TestCompareFailsOnSliceMissingFromBothStores(t *testing.T) {
	f := newFixture(t, baseABIs, baseABIs)
	for _, store := range []string{f.storeA, f.storeB} {
		if err := os.RemoveAll(filepath.Join(store, "history_0000010001-0000020000")); err != nil {
			t.Fatal(err)
		}
	}

	report := f.compare(t, 1, 30000)
	if report.Status != "failed" || report.Differences[DiffCoverageHole] != 10000 || report.TotalDifferences != 10000 {
		t.Fatalf("want 10000 blocks of COVERAGE_HOLE, got %s with %v: %+v", report.Status, report.Differences, report.Issues)
	}
	if len(report.Issues) != 1 || !strings.Contains(report.Issues[0].Message, "10001-20000") {
		t.Errorf("want one issue naming blocks 10001-20000, got %+v", report.Issues)
	}
}

func TestCompareSnapshotStartBoundary(t *testing.T) {
	f := newFixture(t, baseABIs, baseABIs)
	for _, store := range []string{f.storeA, f.storeB} {
		keepBlocks(t, store, "history_0000000001-0000010000", func(bn uint32) bool { return bn > 5000 })
	}

	defaulted := f.compare(t, 0, 10000)
	if defaulted.Status != "passed" || defaulted.StartBlock != 5001 || defaulted.BlocksRequested != 5000 || defaulted.BlocksCompared != 5000 {
		t.Errorf("default start: want passed from 5001 with 5000 blocks, got %s from %d with %d requested and %d compared: %v", defaulted.Status, defaulted.StartBlock, defaulted.BlocksRequested, defaulted.BlocksCompared, defaulted.Differences)
	}

	explicit := f.compare(t, 5001, 10000)
	if explicit.Status != "passed" || explicit.BlocksCompared != 5000 {
		t.Errorf("start at the snapshot boundary: want passed with 5000 blocks, got %s with %d: %v", explicit.Status, explicit.BlocksCompared, explicit.Differences)
	}

	early := f.compare(t, 1, 10000)
	if early.Status != "failed" || early.Differences[DiffCoverageHole] != 4999 || early.BlocksRequested != 9999 {
		t.Errorf("start before the snapshot boundary: want 4999 blocks of COVERAGE_HOLE out of 9999 requested, got %s with %v and %d requested", early.Status, early.Differences, early.BlocksRequested)
	}
}

func TestCompareGenesisBlockIsNotRequired(t *testing.T) {
	f := newFixture(t, baseABIs, baseABIs)

	report := f.compare(t, 1, 100)
	if report.Status != "passed" || report.BlocksRequested != 99 || report.BlocksCompared != 99 {
		t.Errorf("want passed with 99 blocks requested and compared, got %s with %d and %d: %v", report.Status, report.BlocksRequested, report.BlocksCompared, report.Differences)
	}
}
