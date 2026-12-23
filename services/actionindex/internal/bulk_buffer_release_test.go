package internal

import (
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
)

func TestSetBulkModeFalseReleasesBulkBuffers(t *testing.T) {
	tmpDir := t.TempDir()
	db, err := pebble.Open(filepath.Join(tmpDir, "db"), &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	idx, err := NewIndexes(db, tmpDir)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()

	const perCommit = bulkBufferStartCap + bulkBufferStartCap/4
	seq := uint64(1)
	batch := make([]ActionEntry, perCommit)
	for c := range 2 {
		for i := range batch {
			batch[i] = ActionEntry{Account: uint64(i%1000 + 1), Contract: 7, Action: 9, GlobalSeq: seq}
			seq++
		}
		idx.AddBatch(batch)
		if err := idx.Commit(uint32(c+1), uint32(c+1)); err != nil {
			t.Fatal(err)
		}
	}
	b := idx.bulkBuffer
	if cap(b.bufferA) <= bulkBufferStartCap || cap(b.bufferB) <= bulkBufferStartCap {
		t.Fatalf("setup did not grow both buffers: caps %d, %d", cap(b.bufferA), cap(b.bufferB))
	}

	idx.SetBulkMode(false)
	if cap(b.bufferA) != bulkBufferStartCap || cap(b.bufferB) != bulkBufferStartCap {
		t.Fatalf("buffer caps after leaving bulk mode = %d, %d; want %d", cap(b.bufferA), cap(b.bufferB), bulkBufferStartCap)
	}

	idx.SetBulkMode(true)
	const account = 5000
	for i := range 10 {
		idx.Add(account, 7, 9, seq+uint64(i), 0)
	}
	if err := idx.Commit(3, 3); err != nil {
		t.Fatal(err)
	}
	if n := idx.BulkPending(); n != 0 {
		t.Fatalf("bulk pending after commit = %d", n)
	}
	got, err := idx.chunkReader.GetLastN(account, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 10 || got[0] != seq || got[9] != seq+9 {
		t.Fatalf("re-entered bulk mode indexed %v", got)
	}
}
