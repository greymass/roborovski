package internal

import (
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/coremanifest"
	"github.com/greymass/roborovski/libraries/corereader"
)

type transactionHistory struct {
	corereader.Reader
	blocks map[uint32][]string
}

func (h transactionHistory) GetTransactionIDsOnly(block uint32) ([]string, string, string, error) {
	return h.blocks[block], "", "", nil
}

func TestLiveMergeWithoutBulkPartitions(t *testing.T) {
	id := strings.Repeat("ab", 32)
	history := transactionHistory{blocks: map[uint32][]string{2: {id}}}
	idx, err := NewTrxIndex(t.TempDir(), history)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	syncer := NewLiveSyncer(idx, nil, &Config{})
	if _, err := syncer.processBlock(&BlockData{BlockNum: 2, TrxIDs: []string{id}}); err != nil {
		t.Fatal(err)
	}
	idx.SetLastIndexedBlock(2)
	if err := syncer.TriggerMerge(); err != nil {
		t.Fatal(err)
	}
	if idx.WALEntryCount() != 0 {
		t.Fatal("WAL still contains merged transactions")
	}
	if block, err := idx.Lookup(id); err != nil || block != 2 {
		t.Fatalf("lookup after first merge = %d, %v", block, err)
	}
}

func TestStreamLookupFollowsPublishedHistory(t *testing.T) {
	root := t.TempDir()
	if err := os.CopyFS(root, os.DirFS("../../../libraries/corereader/testdata/slices")); err != nil {
		t.Fatal(err)
	}
	publish := func(head uint32) {
		t.Helper()
		m := &coremanifest.Manifest{Epoch: 1, Head: head, SliceIndexLen: head - 20000}
		if err := coremanifest.WriteManifest(root, m); err != nil {
			t.Fatal(err)
		}
		if err := coremanifest.WritePublished(root, m); err != nil {
			t.Fatal(err)
		}
	}
	publish(29999)
	history, err := corereader.Open(root, corereader.DefaultOpenConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer history.Close()
	idx, err := NewTrxIndex(t.TempDir(), history)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	reader, err := corereader.NewSliceReader("../../../libraries/corereader/testdata/slices")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	ids, _, _, err := reader.GetTransactionIDsOnly(30000)
	if err != nil || len(ids) == 0 {
		t.Fatalf("fixture transactions = %v, %v", ids, err)
	}
	syncer := NewLiveSyncer(idx, nil, &Config{})
	if _, err := syncer.processBlock(&BlockData{BlockNum: 30000, TrxIDs: ids}); err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Lookup(ids[0]); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unpublished block lookup error = %v", err)
	}
	publish(30000)
	if got, err := idx.Lookup(ids[0]); err != nil || got != 30000 {
		t.Fatalf("lookup after publication = %d, %v", got, err)
	}
}
