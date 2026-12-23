package corereader

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestByteBudgetNeverExceedsLimit(t *testing.T) {
	b := newByteBudget(100)
	abort := make(chan struct{})
	var held, over atomic.Int64
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Add(1)
		go func(n int64) {
			defer wg.Done()
			if !b.acquire(n, abort) {
				t.Error("acquire aborted")
				return
			}
			if now := held.Add(n); now > 100 {
				over.Add(1)
			}
			time.Sleep(time.Millisecond)
			held.Add(-n)
			b.release(n)
		}(int64(10 + i%40))
	}
	wg.Wait()
	if over.Load() != 0 {
		t.Fatalf("budget exceeded %d times", over.Load())
	}
	if b.inUse() != 0 || b.peak() > 100 {
		t.Fatalf("in use %d, peak %d", b.inUse(), b.peak())
	}
}

func TestByteBudgetAdmitsOversizeAlone(t *testing.T) {
	b := newByteBudget(100)
	abort := make(chan struct{})
	if !b.acquire(30, abort) {
		t.Fatal("first acquire failed")
	}
	got := make(chan bool, 1)
	go func() { got <- b.acquire(500, abort) }()
	select {
	case <-got:
		t.Fatal("oversize admitted beside another holder")
	case <-time.After(20 * time.Millisecond):
	}
	b.release(30)
	select {
	case ok := <-got:
		if !ok || b.inUse() != 500 {
			t.Fatalf("oversize acquire %v, in use %d", ok, b.inUse())
		}
	case <-time.After(time.Second):
		t.Fatal("oversize never admitted once alone")
	}
}

func TestByteBudgetAbortUnblocksWaiter(t *testing.T) {
	b := newByteBudget(10)
	abort := make(chan struct{})
	b.acquire(10, abort)
	got := make(chan bool, 1)
	go func() { got <- b.acquire(5, abort) }()
	close(abort)
	select {
	case ok := <-got:
		if ok {
			t.Fatal("acquire succeeded after abort")
		}
	case <-time.After(time.Second):
		t.Fatal("abort left the waiter blocked")
	}
}

type budgetRecorder struct {
	syncer   *Syncer
	next     uint32
	end      uint32
	withData int
	blocks   int
}

func (p *budgetRecorder) ProcessBlock(Block) error { return nil }

func (p *budgetRecorder) ProcessBatch(blocks []Block) error {
	for i := range blocks {
		if blocks[i].BlockNum != p.next {
			return fmt.Errorf("batch block %d, want %d", blocks[i].BlockNum, p.next)
		}
		if blocks[i].HasActionData() {
			p.withData++
		}
		p.blocks++
		p.next++
	}
	return nil
}

func (p *budgetRecorder) ShouldCommit(int) bool { return true }

func (p *budgetRecorder) Commit(block uint32, _ bool) error {
	if block == p.end {
		p.syncer.Stop()
	}
	return nil
}

func (p *budgetRecorder) Flush() error { return nil }

func runBulk(t *testing.T, cfg SyncConfig) (*budgetRecorder, *byteBudget) {
	t.Helper()
	const lib = 30000
	open := DefaultOpenConfig()
	open.StartBlock = 2
	reader, err := Open("testdata/slices", open)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	cfg.BulkThreshold = 1000
	cfg.LogInterval = time.Hour
	p := &budgetRecorder{next: 2, end: lib}
	p.syncer = NewSyncer(reader, cfg)
	timeout := time.AfterFunc(10*time.Second, p.syncer.Stop)
	defer timeout.Stop()
	if err := p.syncer.SyncActions(p, 2); err != nil {
		t.Fatal(err)
	}
	if p.next != lib+1 {
		t.Fatalf("next block %d, want %d", p.next, lib+1)
	}
	return p, p.syncer.currentBudget()
}

func TestBulkSyncBudgetKeepsOrder(t *testing.T) {
	for _, limit := range []int64{1, 1 << 20, 1 << 40} {
		_, budget := runBulk(t, SyncConfig{Workers: 4, BulkMemoryBytes: limit})
		if budget == nil {
			t.Fatal("budget not set")
		}
		if budget.inUse() != 0 {
			t.Fatalf("limit %d: %d bytes still held after sync", limit, budget.inUse())
		}
	}
}

func TestBulkSyncSkipsActionData(t *testing.T) {
	kept, _ := runBulk(t, SyncConfig{Workers: 2, RetainActionData: true})
	if kept.withData == 0 {
		t.Fatal("RetainActionData gave bulk blocks no action data")
	}
	skipped, _ := runBulk(t, SyncConfig{Workers: 2, RetainActionData: true, BulkSkipActionData: true})
	if skipped.withData != 0 {
		t.Fatalf("BulkSkipActionData left action data on %d blocks", skipped.withData)
	}
}

type failingRecorder struct{ budgetRecorder }

func (p *failingRecorder) ProcessBatch(blocks []Block) error {
	if blocks[0].BlockNum > 10000 {
		return fmt.Errorf("refused block %d", blocks[0].BlockNum)
	}
	return p.budgetRecorder.ProcessBatch(blocks)
}

func TestBulkSyncBudgetReturnsOnBatchError(t *testing.T) {
	open := DefaultOpenConfig()
	open.StartBlock = 2
	reader, err := Open("testdata/slices", open)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	p := &failingRecorder{budgetRecorder{next: 2, end: 30000}}
	p.syncer = NewSyncer(reader, SyncConfig{Workers: 4, BulkThreshold: 1000, LogInterval: time.Hour, BulkMemoryBytes: 1})
	done := make(chan error, 1)
	go func() { done <- p.syncer.SyncActions(p, 2) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("sync returned no error after a refused batch")
		}
	case <-time.After(10 * time.Second):
		p.syncer.Stop()
		t.Fatal("sync hung after a refused batch")
	}
}

func TestSliceGlobalsSkipsUnknownRanges(t *testing.T) {
	globals := sliceGlobals([]SliceInfo{
		{SliceNum: 1, GlobMin: 100, GlobMax: 199},
		{SliceNum: 2, GlobMin: 0, GlobMax: 3542102232},
		{SliceNum: 3, GlobMin: 500, GlobMax: 400},
	})
	if len(globals) != 1 || globals[1] != 100 {
		t.Fatalf("globals %v, want only slice 1 with 100", globals)
	}
}

func TestLargestSliceCostCountsOnlySlicesStillToSync(t *testing.T) {
	infos := []SliceInfo{
		{SliceNum: 2, StartBlock: 20001, MaxBlock: 30000, EndBlock: 30000, GlobMin: 501, GlobMax: 600},
		{SliceNum: 0, StartBlock: 1, MaxBlock: 10000, EndBlock: 10000, GlobMin: 1, GlobMax: 400},
		{SliceNum: 1, StartBlock: 10001, MaxBlock: 20000, EndBlock: 20000, GlobMin: 401, GlobMax: 500},
		{SliceNum: 3, StartBlock: 30001, MaxBlock: 40000, EndBlock: 35000},
	}
	got := LargestSliceCost(infos, 2)
	if got.Slice.SliceNum != 0 || got.Actions != 400 || got.Bytes != int64(400*seedBytesPerGlobal*sliceExtractFactor) {
		t.Fatalf("from block 2: %+v", got)
	}
	got = LargestSliceCost(infos, 15000)
	if got.Slice.SliceNum != 1 || got.Actions != 100 {
		t.Fatalf("from block 15000: %+v", got)
	}
	got = LargestSliceCost(infos, 32000)
	if got.Slice.SliceNum != 3 || got.Actions != 100 {
		t.Fatalf("open slice without globals is costed as the one before it: %+v", got)
	}
	if got := LargestSliceCost(infos, 50000); got.Bytes != 0 {
		t.Fatalf("past the last slice: %+v", got)
	}
}
