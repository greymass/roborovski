package internal

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/greymass/roborovski/libraries/corereader"
)

type replayStream struct {
	blocks chan BlockData
	lib    uint32
	closed bool
}

func (s *replayStream) NextBlockTrxIDsWithTimeout(timeout time.Duration) (uint32, []string, error) {
	select {
	case block := <-s.blocks:
		s.lib = max(s.lib, block.BlockNum)
		return block.BlockNum, block.TrxIDs, nil
	case <-time.After(timeout):
		return 0, nil, nil
	}
}

func (s *replayStream) GetStateProps(bool) (uint32, uint32, error) {
	return s.lib, s.lib, nil
}

func (s *replayStream) Close() error {
	s.closed = true
	return nil
}

func TestStreamReplayAndLiveSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first := strings.Repeat("ab", 32)
		last := strings.Repeat("cd", 32)
		blocks := map[uint32][]string{2: {first}, 6: {last}}
		history := transactionHistory{blocks: make(map[uint32][]string)}
		idx, err := NewTrxIndex(t.TempDir(), history)
		if err != nil {
			t.Fatal(err)
		}
		defer idx.Close()
		cfg := &Config{SyncSource: "stream://core:9401", MergeIntervalMin: 60}
		stream := &replayStream{lib: 4, blocks: make(chan BlockData, 1)}
		source, err := idx.openBlockSource(t.Context(), cfg, func(address string, start uint32) (transactionStream, error) {
			if address != cfg.SyncSource || start != 2 {
				t.Fatalf("stream request = %s from %d", address, start)
			}
			return stream, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if idx.GetMeta().Mode != "live" {
			t.Fatal("fresh stream index stayed in bulk mode")
		}
		syncer := NewLiveSyncer(idx, source, cfg)
		if err := syncer.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() {
			syncer.Stop()
			source.Close()
			if !stream.closed {
				t.Error("stream left open")
			}
		}()
		for block := uint32(2); block <= 6; block++ {
			stream.blocks <- BlockData{BlockNum: block, TrxIDs: blocks[block]}
			synctest.Wait()
			if got := idx.LastIndexedBlock(); got != block {
				t.Fatalf("indexed through %d, want %d", got, block)
			}
			if _, lib, err := source.GetStateProps(); err != nil || lib != max(4, block) {
				t.Fatalf("LIB at block %d = %d, %v", block, lib, err)
			}
			if block == 4 {
				time.Sleep(200 * time.Millisecond)
				if got := idx.LastIndexedBlock(); got != 4 {
					t.Fatalf("timeout moved the index to %d", got)
				}
			}
		}
		if _, err := idx.Lookup(last); !errors.Is(err, ErrNotFound) {
			t.Fatalf("lookup without matching history = %v", err)
		}
		for block, ids := range blocks {
			history.blocks[block] = ids
			if got, err := idx.Lookup(ids[0]); err != nil || got != block {
				t.Fatalf("history lookup = %d, %v, want %d", got, err, block)
			}
		}
	})
}

func TestStreamResumesAfterPendingBulkRuns(t *testing.T) {
	id := strings.Repeat("ab", 32)
	history := transactionHistory{blocks: map[uint32][]string{7: {id}}}
	idx, err := NewTrxIndex(t.TempDir(), history)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	cfg := &Config{Workers: 1, BulkBufferMB: 1}
	bulk := NewBulkIndexer(idx, history, cfg)
	if err := bulk.ProcessRange(t.Context(), 2, 7); err != nil {
		t.Fatal(err)
	}
	idx.SetLastIndexedBlock(0)
	cfg.SyncSource = "stream://core:9401"
	source, err := idx.openBlockSource(t.Context(), cfg, func(_ string, start uint32) (transactionStream, error) {
		if start != 8 {
			t.Fatalf("requested block %d, want 8", start)
		}
		return &replayStream{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if got, err := idx.Lookup(id); err != nil || got != 7 {
		t.Fatalf("lookup from saved bulk run = %d, %v", got, err)
	}
}

func TestLocalSyncScansSlicesThenPolls(t *testing.T) {
	history, err := corereader.Open("../../../libraries/corereader/testdata/slices", corereader.DefaultOpenConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer history.Close()
	idx, err := NewTrxIndex(t.TempDir(), history)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	idx.SetLastIndexedBlock(29997)
	source, err := idx.OpenBlockSource(t.Context(), &Config{Workers: 1, BulkBufferMB: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if got := idx.LastIndexedBlock(); got != 30000 || idx.GetMeta().Mode != "live" {
		t.Fatalf("index after local catch-up: %+v", idx.GetMeta())
	}
	poll, ok := source.(*PollingBlockSource)
	if !ok || poll.currentBlock != 30001 {
		t.Fatalf("expected polling from block 30001, got %+v", source)
	}
}
