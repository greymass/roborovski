package internal

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// zeroReads makes the first n reads of a file ending in suffix at offset off return zeros (n < 0: every read), as ZFS before 2.1.12 can.
func zeroReads(t *testing.T, suffix string, off int64, n int) *int {
	t.Helper()
	orig := storeReadAt
	var mu sync.Mutex
	hits := 0
	storeReadAt = func(f *os.File, buf []byte, at int64) (int, error) {
		k, err := orig(f, buf, at)
		mu.Lock()
		defer mu.Unlock()
		if at == off && strings.HasSuffix(f.Name(), suffix) && (n < 0 || hits < n) {
			hits++
			clear(buf)
		}
		return k, err
	}
	t.Cleanup(func() { storeReadAt = orig })
	return &hits
}

func sliceEntry(t *testing.T, dir string, i int) BlockIndexEntry {
	t.Helper()
	idx, err := LoadBlockIndex(filepath.Join(dir, "blocks.index"))
	if err != nil {
		t.Fatal(err)
	}
	return idx.GetAllEntries()[i]
}

func firstABIOffset(t *testing.T, dir string) int64 {
	t.Helper()
	index, err := os.ReadFile(filepath.Join(dir, "abis.index"))
	if err != nil {
		t.Fatal(err)
	}
	return int64(binary.LittleEndian.Uint64(index[12:20]))
}

func warnings(issues []ValidationIssue, kind string) []ValidationIssue {
	var out []ValidationIssue
	for _, i := range issues {
		if i.Severity == "WARNING" && i.Type == kind {
			out = append(out, i)
		}
	}
	return out
}

func TestFullValidationRereadsAZeroedRecord(t *testing.T) {
	const slice = "history_0000010001-0000020000"
	for _, tc := range []struct {
		name       string
		zeroed     int
		wantZeroed int
		passes     bool
	}{
		{"one zeroed read passes with a warning", 1, 1, true},
		{"zeros on every read stay an error", -1, storeReadAttempts, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, _ := committedStore(t)
			e := sliceEntry(t, filepath.Join(root, slice), 100)
			hits := zeroReads(t, filepath.Join(slice, "data.log"), int64(e.Offset), tc.zeroed)

			r := validate(t, root)

			if *hits != tc.wantZeroed {
				t.Errorf("zeroed %d reads, want %d", *hits, tc.wantZeroed)
			}
			if tc.passes {
				w := warnings(r.Issues, "RECORD_REREAD")
				if r.Status != "passed" || len(w) != 1 || w[0].BlockNum != e.BlockNum {
					t.Fatalf("status %s, errors %+v, rereads %+v; want a pass with one RECORD_REREAD at block %d", r.Status, issueTypes(r), w, e.BlockNum)
				}
				return
			}
			if r.Status != "failed" || issueTypes(r)["RECORD_CORRUPT"] != 1 {
				t.Fatalf("status %s with errors %+v, want one RECORD_CORRUPT", r.Status, issueTypes(r))
			}
		})
	}
}

func TestCompareRereadsZeroedReads(t *testing.T) {
	const slice = "history_0000020001-0000030000"
	for _, tc := range []struct {
		name   string
		suffix func(f fixture) string
		offset func(t *testing.T, f fixture) int64
	}{
		{"block frame", func(f fixture) string { return filepath.Join(slice, "data.log") }, func(t *testing.T, f fixture) int64 {
			return int64(sliceEntry(t, filepath.Join(f.storeB, slice), 42).Offset)
		}},
		{"slice sha256", func(f fixture) string { return filepath.Join(slice, "data.log") }, func(t *testing.T, f fixture) int64 { return 0 }},
		{"ABI header", func(f fixture) string { return filepath.Join(f.abiB, "abis.dat") }, func(t *testing.T, f fixture) int64 { return firstABIOffset(t, f.abiB) }},
		{"ABI content", func(f fixture) string { return filepath.Join(f.abiB, "abis.dat") }, func(t *testing.T, f fixture) int64 { return firstABIOffset(t, f.abiB) + 16 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, baseABIs, baseABIs)
			hits := zeroReads(t, tc.suffix(f), tc.offset(t, f), 1)

			report := f.compare(t, 0, 0)

			if *hits != 1 {
				t.Fatalf("zeroed %d reads, want 1", *hits)
			}
			if report.TotalDifferences != 0 || report.Rereads != 1 || len(warnings(report.Issues, "REREAD")) != 1 {
				t.Fatalf("differences %v, rereads %d, issues %+v; want a pass with one REREAD", report.Differences, report.Rereads, report.Issues)
			}
		})
	}
}
