package internal

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/greymass/roborovski/libraries/coremanifest"
)

func TestFindLastBlockInIndexReadsGlobRange(t *testing.T) {
	data, err := os.ReadFile(filepath.Join(fixtureSlices, "slices.json"))
	if err != nil {
		t.Fatal(err)
	}
	var infos []SliceInfo
	if err := json.Unmarshal(data, &infos); err != nil {
		t.Fatal(err)
	}
	v := &Validator{}
	for _, info := range infos {
		dir := filepath.Join(fixtureSlices, filepathForSlice(info))
		endBlock, globMin, globMax, err := v.findLastBlockInIndex(filepath.Join(dir, "blocks.index"))
		if err != nil {
			t.Fatal(err)
		}
		if endBlock != info.EndBlock || globMin != info.GlobMin || globMax != info.GlobMax {
			t.Errorf("slice %d: got end=%d glob=%d-%d, slices.json says end=%d glob=%d-%d",
				info.SliceNum, endBlock, globMin, globMax, info.EndBlock, info.GlobMin, info.GlobMax)
		}
	}
}

func TestValidateDataLogCountsCRCTrailer(t *testing.T) {
	root := t.TempDir()
	copyTree(t, fixtureSlices, root)
	dir := filepath.Join(root, "history_0000000001-0000010000")
	dataPath := filepath.Join(dir, "data.log")
	info, err := os.Stat(dataPath)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := LoadBlockIndex(filepath.Join(dir, "blocks.index"))
	if err != nil {
		t.Fatal(err)
	}
	slice := SliceInfo{StartBlock: 1, EndBlock: 10000, MaxBlock: 10000}
	v := NewValidator(root, 1, 1000, true, false, 0, false, true)

	if issues := v.validateDataLog(slice, dir, idx); len(issues) != 0 {
		t.Fatalf("intact data.log reported issues: %+v", issues)
	}

	if err := os.Truncate(dataPath, info.Size()-2); err != nil {
		t.Fatal(err)
	}
	issues := v.validateDataLog(slice, dir, idx)
	if len(issues) != 1 || issues[0].Type != "DATA_OUT_OF_BOUNDS" {
		t.Fatalf("truncated CRC trailer: got %+v, want one DATA_OUT_OF_BOUNDS", issues)
	}
}

func filepathForSlice(info SliceInfo) string {
	return fmt.Sprintf("history_%010d-%010d", info.StartBlock, info.MaxBlock)
}

// committedStore copies the fixture and makes slice 2 the head slice of a manifest at block 25000, with uncommitted entries and bytes after it.
func committedStore(t *testing.T) (string, *coremanifest.Manifest) {
	t.Helper()
	root := t.TempDir()
	copyTree(t, fixtureSlices, root)
	dir := filepath.Join(root, "history_0000020001-0000030000")
	idx, err := LoadBlockIndex(filepath.Join(dir, "blocks.index"))
	if err != nil {
		t.Fatal(err)
	}
	const head = 25000
	var n int
	var last BlockIndexEntry
	for i, e := range idx.GetAllEntries() {
		if e.BlockNum == head {
			n, last = i+1, e
		}
	}
	index, err := os.ReadFile(filepath.Join(dir, "blocks.index"))
	if err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint32(index[0:4], 0)
	if err := os.WriteFile(filepath.Join(dir, "blocks.index"), index, 0644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(filepath.Join(dir, "data.log"))
	if err != nil {
		t.Fatal(err)
	}
	payload, _, err := readRecord(f, last)
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	m := &coremanifest.Manifest{Epoch: 1, Head: head, SliceIndexLen: uint32(n), SliceDataEnd: last.Offset + 4 + uint64(last.Size) + 4}
	copy(m.HeadID[:], payload[8:40])
	if err := coremanifest.WriteManifest(root, m); err != nil {
		t.Fatal(err)
	}
	return root, m
}

func validate(t *testing.T, root string) *ValidationReport {
	t.Helper()
	report, err := NewValidator(root, 2, 1000, true, false, 0, false, true).ValidateStorage()
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func issueTypes(r *ValidationReport) map[string]int {
	types := map[string]int{}
	for _, i := range r.Issues {
		if i.Severity == "ERROR" {
			types[i.Type]++
		}
	}
	return types
}

func TestFullValidationFollowsTheManifest(t *testing.T) {
	root, m := committedStore(t)
	r := validate(t, root)
	if r.Status != "passed" {
		t.Fatalf("committed store failed: %+v", issueTypes(r))
	}
	if r.Summary.CommittedHead != m.Head || r.Summary.TotalBlocks != m.Head-1 {
		t.Fatalf("committed head %d, %d blocks; want head %d and blocks 2-%d", r.Summary.CommittedHead, r.Summary.TotalBlocks, m.Head, m.Head)
	}
}

func TestFullValidationRejectsDamagedCommittedContent(t *testing.T) {
	for _, tc := range []struct {
		name   string
		damage func(t *testing.T, root string, m *coremanifest.Manifest)
		want   string
	}{
		{"flipped byte in a finalized slice", func(t *testing.T, root string, _ *coremanifest.Manifest) {
			flipByte(t, filepath.Join(root, "history_0000010001-0000020000", "data.log"), 5000)
		}, "RECORD_CORRUPT"},
		{"flipped byte in the head slice", func(t *testing.T, root string, m *coremanifest.Manifest) {
			flipByte(t, filepath.Join(root, "history_0000020001-0000030000", "data.log"), int64(m.SliceDataEnd)-20)
		}, "RECORD_CORRUPT"},
		{"head ID differs from the manifest", func(t *testing.T, root string, m *coremanifest.Manifest) {
			m.HeadID[0] ^= 0xff
			if err := coremanifest.WriteManifest(root, m); err != nil {
				t.Fatal(err)
			}
		}, "HEAD_ID_MISMATCH"},
		{"committed index entries missing", func(t *testing.T, root string, m *coremanifest.Manifest) {
			path := filepath.Join(root, "history_0000020001-0000030000", "blocks.index")
			if err := os.Truncate(path, int64(4+(m.SliceIndexLen-1)*32)); err != nil {
				t.Fatal(err)
			}
		}, "INDEX_LOAD_FAILED"},
		{"committed data truncated", func(t *testing.T, root string, m *coremanifest.Manifest) {
			path := filepath.Join(root, "history_0000020001-0000030000", "data.log")
			if err := os.Truncate(path, int64(m.SliceDataEnd)-1); err != nil {
				t.Fatal(err)
			}
		}, "DATA_OUT_OF_BOUNDS"},
		{"sequence repeated between two blocks", func(t *testing.T, root string, _ *coremanifest.Manifest) {
			repeatLastSequence(t, filepath.Join(root, "history_0000010001-0000020000", "blocks.index"), 500)
		}, "SEQUENCE_OVERLAP"},
		{"sequence repeated between two slices", func(t *testing.T, root string, _ *coremanifest.Manifest) {
			repeatLastSequence(t, filepath.Join(root, "history_0000010001-0000020000", "blocks.index"), 0)
		}, "SEQUENCE_OVERLAP"},
		{"data after a finalized slice's last indexed block", func(t *testing.T, root string, _ *coremanifest.Manifest) {
			f, err := os.OpenFile(filepath.Join(root, "history_0000010001-0000020000", "data.log"), os.O_APPEND|os.O_WRONLY, 0644)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if _, err := f.Write(make([]byte, 40)); err != nil {
				t.Fatal(err)
			}
		}, "UNINDEXED_DATA"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, m := committedStore(t)
			tc.damage(t, root, m)
			r := validate(t, root)
			if r.Status != "failed" || issueTypes(r)[tc.want] == 0 {
				t.Fatalf("status %s with errors %+v, want a %s error", r.Status, issueTypes(r), tc.want)
			}
		})
	}
}

func flipByte(t *testing.T, path string, at int64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	b := []byte{0}
	if _, err := f.ReadAt(b, at); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b, at); err != nil {
		t.Fatal(err)
	}
}

// repeatLastSequence lowers the first global sequence of one blocks.index entry by 1, onto the last one of the block before it.
func repeatLastSequence(t *testing.T, path string, entry int) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	at := data[4+entry*32+16:]
	binary.LittleEndian.PutUint64(at, binary.LittleEndian.Uint64(at)-1)
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
}

func TestSequenceOverlapsAllowGapsAndBlocksWithoutActions(t *testing.T) {
	block := func(num uint32, first, last uint64) BlockIndexEntry {
		return BlockIndexEntry{BlockNum: num, GlobMin: first, GlobMax: last}
	}
	entries := []BlockIndexEntry{block(2, 0, 0), block(3, 1, 4), block(4, 0, 0), block(5, 6, 6), block(6, 6, 9)}
	overlaps := sequenceOverlaps(entries)
	if len(overlaps) != 1 || overlaps[0] != (sequenceOverlap{block: 6, first: 6, last: 6}) {
		t.Fatalf("overlaps %+v, want one at block 6", overlaps)
	}
}

func TestCoverageReportsUnindexedRecordBetweenBlocks(t *testing.T) {
	root := t.TempDir()
	copyTree(t, fixtureSlices, root)
	dir := filepath.Join(root, "history_0000000001-0000010000")
	idx, err := LoadBlockIndex(filepath.Join(dir, "blocks.index"))
	if err != nil {
		t.Fatal(err)
	}
	idx.entries = append(idx.entries[:100:100], idx.entries[101:]...)
	issues := validateCoverage(SliceInfo{StartBlock: 1, EndBlock: 10000, MaxBlock: 10000, Finalized: true}, filepath.Join(dir, "data.log"), idx)
	if len(issues) != 1 || issues[0].Type != "UNINDEXED_DATA" || issues[0].BlockNum != idx.entries[100].BlockNum {
		t.Fatalf("got %+v, want one UNINDEXED_DATA before block %d", issues, idx.entries[100].BlockNum)
	}
}
