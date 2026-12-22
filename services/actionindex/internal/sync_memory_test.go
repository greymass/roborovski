package internal

import (
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/v2"
)

func TestBulkMemorySharesSplitTheBudget(t *testing.T) {
	sliceBytes, commitEntries, memtableMB := BulkMemoryShares(8)
	if sliceBytes != 4<<30 || commitEntries != (2<<30)/bulkEntryBytes || memtableMB != 2048 {
		t.Fatalf("shares of 8 GB: slices %d, commit entries %d, memtables %d MB", sliceBytes, commitEntries, memtableMB)
	}
}

func TestShouldCommitOnBufferedEntries(t *testing.T) {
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
	idx.SetBulkMode(true)
	defer idx.Close()

	syncer := &Syncer{indexes: idx, config: &Config{}, bulkCommitInterval: 20000, bulkCommitEntries: 3}
	proc := NewAccountHistoryProcessor(syncer)

	if proc.ShouldCommit(10000) {
		t.Fatal("committed with an empty buffer below the block interval")
	}
	idx.AddBatch([]ActionEntry{{Account: 1, GlobalSeq: 1}, {Account: 2, GlobalSeq: 2}})
	if proc.ShouldCommit(10000) {
		t.Fatal("committed below the entry threshold")
	}
	idx.AddBatch([]ActionEntry{{Account: 3, GlobalSeq: 3}})
	if !proc.ShouldCommit(10000) {
		t.Fatal("did not commit at the entry threshold")
	}
	if !proc.ShouldCommit(20000) {
		t.Fatal("did not commit at the block interval")
	}
}
