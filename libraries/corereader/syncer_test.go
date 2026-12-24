package corereader

import (
	"fmt"
	"testing"
	"time"
)

type replayReader struct {
	Reader
	next uint32
	lib  uint32
}

func (r *replayReader) IsStreaming() bool { return true }

func (r *replayReader) GetStateProps(bool) (uint32, uint32, error) {
	return r.lib, r.lib, nil
}

func (r *replayReader) GetNextBatch(_ int, _ ActionFilterFunc) ([]RawBlock, error) {
	block := r.next
	r.next++
	if block > r.lib {
		r.lib = block
	}
	return []RawBlock{{BlockNum: block}}, nil
}

type syncRecorder struct {
	syncer  *Syncer
	next    uint32
	end     uint32
	bulk    bool
	flushes int
}

func (p *syncRecorder) ProcessBlock(block Block) error {
	if p.bulk || p.flushes != 1 || block.BlockNum != p.next {
		return fmt.Errorf("unexpected single block %d, want %d after initial flush (bulk=%v, flushes=%d)", block.BlockNum, p.next, p.bulk, p.flushes)
	}
	p.next++
	return nil
}

func (p *syncRecorder) ProcessBatch(blocks []Block) error {
	if !p.bulk || p.flushes != 0 {
		return fmt.Errorf("unexpected batch (bulk=%v, flushes=%d)", p.bulk, p.flushes)
	}
	for _, block := range blocks {
		if block.BlockNum != p.next {
			return fmt.Errorf("batch block %d, want %d", block.BlockNum, p.next)
		}
		p.next++
	}
	return nil
}

func (p *syncRecorder) ShouldCommit(int) bool { return true }

func (p *syncRecorder) Commit(block uint32, bulk bool) error {
	if block != p.next-1 || bulk != p.bulk {
		return fmt.Errorf("commit at %d (bulk=%v), want %d (bulk=%v)", block, bulk, p.next-1, p.bulk)
	}
	if block == p.end {
		p.syncer.Stop()
	}
	return nil
}

func (p *syncRecorder) Flush() error {
	p.flushes++
	return nil
}

func TestSyncActionsCatchUp(t *testing.T) {
	const start, lib = 28800, 30000
	for _, source := range []string{"stream", "slices"} {
		t.Run(source, func(t *testing.T) {
			var reader Reader = &replayReader{next: start, lib: lib}
			p := &syncRecorder{next: start, end: lib + 1}
			if source == "slices" {
				cfg := DefaultOpenConfig()
				cfg.StartBlock = start
				local, err := Open("testdata/slices", cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer local.Close()
				reader = local
				p.bulk = true
				p.end = lib
			}
			p.syncer = NewSyncer(reader, SyncConfig{BulkThreshold: 1000, LogInterval: time.Hour})
			timeout := time.AfterFunc(5*time.Second, p.syncer.Stop)
			defer timeout.Stop()
			if err := p.syncer.SyncActions(p, start); err != nil {
				t.Fatal(err)
			}
			if p.next != p.end+1 || p.flushes != 1 {
				t.Fatalf("next block %d, flushes %d, want %d and 1", p.next, p.flushes, p.end+1)
			}
		})
	}
}

func TestSyncActionsStartsReaderAtStartBlock(t *testing.T) {
	const start, lib = 29990, 30000
	cfg := DefaultOpenConfig()
	cfg.StartBlock = 2
	local, err := Open("testdata/slices", cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	p := &syncRecorder{next: start, end: lib}
	p.syncer = NewSyncer(local, SyncConfig{BulkThreshold: 1000, LogInterval: time.Hour})
	timeout := time.AfterFunc(5*time.Second, p.syncer.Stop)
	defer timeout.Stop()
	if err := p.syncer.SyncActions(p, start); err != nil {
		t.Fatal(err)
	}
	if p.next != p.end+1 {
		t.Fatalf("next block %d, want %d", p.next, p.end+1)
	}
}
