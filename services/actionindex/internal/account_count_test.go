package internal

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/greymass/roborovski/libraries/chain"
)

func putCountChunks(t *testing.T, db *pebble.DB, account, firstBase uint64, chunks, perChunk int) (nextBase uint64) {
	t.Helper()
	batch := db.NewBatch()
	base := firstBase
	for range chunks {
		seqs := make([]uint64, perChunk)
		for i := range seqs {
			seqs[i] = base + uint64(i)
		}
		val, err := EncodeLeanChunk(base, seqs)
		if err != nil {
			t.Fatal(err)
		}
		batch.Set(makeAccountActionsKey(account, base), val, nil)
		base += uint64(perChunk)
	}
	if err := batch.Commit(pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	return base
}

func countReader(db *pebble.DB, finalSeq uint64) *ChunkReader {
	r := NewChunkReader(db, nil)
	r.finalSeq = func() uint64 { return finalSeq }
	return r
}

func mustCount(t *testing.T, r *ChunkReader, account uint64) int {
	t.Helper()
	n, err := r.GetTotalCount(context.Background(), account)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func mustCheckpoint(t *testing.T, r *ChunkReader, account uint64) (countCheckpoint, bool) {
	t.Helper()
	cp, ok, err := r.loadCountCheckpoint(account)
	if err != nil {
		t.Fatal(err)
	}
	return cp, ok
}

func TestTotalCount_SecondReadStartsAtTheCheckpoint(t *testing.T) {
	db, _, cleanup := setupTestDB(t)
	defer cleanup()

	next := putCountChunks(t, db, 7, 1, 1500, 3)
	r := countReader(db, next)
	if got := mustCount(t, r, 7); got != 4500 {
		t.Fatalf("first count = %d, want 4500", got)
	}
	if cp, ok := mustCheckpoint(t, r, 7); !ok || cp.Count != 4500 || cp.ThroughBase != next-3 {
		t.Fatalf("checkpoint = %+v, %v", cp, ok)
	}

	if err := db.DeleteRange(makeAccountActionsKey(7, 1), makeAccountActionsKey(7, next-3), pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	putCountChunks(t, db, 7, next, 2, 3)
	if got := mustCount(t, r, 7); got != 4506 {
		t.Fatalf("count from the checkpoint = %d, want 4506: chunks below it were read again", got)
	}
}

func TestTotalCount_CheckpointStopsAtTheFinalSequence(t *testing.T) {
	db, _, cleanup := setupTestDB(t)
	defer cleanup()

	next := putCountChunks(t, db, 7, 1, 1500, 3)
	last := next - 3
	r := countReader(db, last-1)
	mustCount(t, r, 7)

	val, err := EncodeLeanChunk(last, []uint64{last, last + 1, last + 2, last + 3, last + 4})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Set(makeAccountActionsKey(7, last), val, pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	if got := mustCount(t, r, 7); got != 4502 {
		t.Fatalf("count = %d, want 4502 after the newest chunk was written again with two more entries", got)
	}
}

func TestTotalCount_NoCheckpointForSmallOrUnsettledAccounts(t *testing.T) {
	db, _, cleanup := setupTestDB(t)
	defer cleanup()

	next := putCountChunks(t, db, 7, 1, countCheckpointChunks-1, 1)
	mustCount(t, countReader(db, next), 7)
	putCountChunks(t, db, 8, 1, 1500, 1)
	mustCount(t, countReader(db, 0), 8)
	for _, account := range []uint64{7, 8} {
		if cp, ok := mustCheckpoint(t, countReader(db, 0), account); ok {
			t.Errorf("account %d has checkpoint %+v", account, cp)
		}
	}
}

func TestTotalCount_WALEntriesAlreadyInChunksCountOnce(t *testing.T) {
	db, _, cleanup := setupTestDB(t)
	defer cleanup()

	putCountChunks(t, db, 7, 1, 2, 5)
	walIndex := NewWALIndex()
	for seq := uint64(8); seq <= 12; seq++ {
		walIndex.Add(WALEntry{GlobalSeq: seq, Account: 7, Contract: 1, Action: 1})
	}
	r := NewChunkReader(db, NewWALReader(walIndex))
	if got := mustCount(t, r, 7); got != 12 {
		t.Fatalf("count = %d, want 12", got)
	}
}

type cancelAfter struct {
	context.Context
	calls int
}

func (c *cancelAfter) Err() error {
	if c.calls--; c.calls < 0 {
		return context.Canceled
	}
	return nil
}

func TestTotalCount_CancelledScanKeepsItsProgress(t *testing.T) {
	db, _, cleanup := setupTestDB(t)
	defer cleanup()

	next := putCountChunks(t, db, 7, 1, 5000, 1)
	r := countReader(db, next)
	ctx := &cancelAfter{Context: context.Background(), calls: 8}
	if _, err := r.GetTotalCount(ctx, 7); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if cp, ok := mustCheckpoint(t, r, 7); !ok || cp.Count != 8*countCancelCheckChunks {
		t.Fatalf("checkpoint = %+v, %v, want count %d", cp, ok, 8*countCancelCheckChunks)
	}
	if got := mustCount(t, r, 7); got != 5000 {
		t.Fatalf("count = %d, want 5000", got)
	}
}

func TestAccountStats_StopsWhenTheClientDisconnects(t *testing.T) {
	db, _, cleanup := setupTestDB(t)
	defer cleanup()
	idx, err := NewIndexes(db, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	idx.SetBulkMode(false)

	account := chain.StringToName("big")
	putCountChunks(t, db, account, 1, 5000, 1)

	scanning := make(chan struct{})
	returned := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		idx.chunkReader.finalSeq = func() uint64 {
			close(scanning)
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
			return 0
		}
		rec := httptest.NewRecorder()
		HandleAccountStats(idx, rec, r)
		if rec.Body.Len() > 0 {
			returned <- errors.New("handler answered: " + rec.Body.String())
			return
		}
		returned <- nil
	}))
	defer server.Close()
	idx.countSeeder.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/account/big/stats", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	<-scanning
	cancel()
	if err := <-returned; err != nil {
		t.Fatal(err)
	}
}

func TestCountSeeder_CoversLargeAccountsOnce(t *testing.T) {
	db, _, cleanup := setupTestDB(t)
	defer cleanup()

	putCountChunks(t, db, 5, 1, 2500, 2)
	putCountChunks(t, db, 6, 1, 10, 2)
	putCountChunks(t, db, 9, 1, 1200, 4)
	r := countReader(db, 100_000)
	s := &countSeeder{reader: r, poll: time.Millisecond, segment: 700}
	if err := s.run(context.Background()); err != nil {
		t.Fatal(err)
	}

	for account, want := range map[uint64]uint64{5: 5000, 9: 4800} {
		if cp, ok := mustCheckpoint(t, r, account); !ok || cp.Count != want {
			t.Errorf("account %d checkpoint = %+v, %v, want count %d", account, cp, ok, want)
		}
		if got := mustCount(t, r, account); got != int(want) {
			t.Errorf("account %d count = %d, want %d", account, got, want)
		}
	}
	if cp, ok := mustCheckpoint(t, r, 6); ok {
		t.Errorf("small account has checkpoint %+v", cp)
	}
	if cursor, err := r.loadCountSeedCursor(); err != nil || cursor != math.MaxUint64 {
		t.Errorf("cursor = %d, %v, want done", cursor, err)
	}

	putCountChunks(t, db, 10, 1, 1200, 1)
	if err := s.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := mustCheckpoint(t, r, 10); ok {
		t.Error("a finished pass ran again")
	}
}

func TestCountSeeder_ResumesAtTheInterruptedAccount(t *testing.T) {
	db, _, cleanup := setupTestDB(t)
	defer cleanup()

	putCountChunks(t, db, 5, 1, 1200, 1)
	putCountChunks(t, db, 9, 1, 3000, 1)
	r := countReader(db, 100_000)
	s := &countSeeder{reader: r, poll: time.Millisecond, segment: 1000}
	if err := s.run(&cancelAfter{Context: context.Background(), calls: 9}); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if cursor, _ := r.loadCountSeedCursor(); cursor != 9 {
		t.Fatalf("cursor = %d, want 9", cursor)
	}
	if err := s.run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if cp, ok := mustCheckpoint(t, r, 9); !ok || cp.Count != 3000 {
		t.Fatalf("checkpoint = %+v, %v, want count 3000", cp, ok)
	}
}

func TestIndexes_LiveCountsMatchAfterCompactions(t *testing.T) {
	db, _, cleanup := setupTestDB(t)
	defer cleanup()
	idx, err := NewIndexes(db, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	idx.SetBulkMode(false)
	idx.walCompactor.Stop()

	const account = 7
	putCountChunks(t, db, account, 1, 1100, 1)
	seq := uint64(2000)
	for round := range 4 {
		for range 3 {
			idx.Add(account, 1, 1, seq, 0)
			seq++
		}
		if err := idx.Commit(uint32(round+1), uint32(round+1)); err != nil {
			t.Fatal(err)
		}
		if got, want := mustCount(t, idx.chunkReader, account), 1100+3*(round+1); got != want {
			t.Fatalf("round %d before compaction: count = %d, want %d", round, got, want)
		}
		if err := idx.walCompactor.Compact(); err != nil {
			t.Fatal(err)
		}
		if got, want := mustCount(t, idx.chunkReader, account), 1100+3*(round+1); got != want {
			t.Fatalf("round %d after compaction: count = %d, want %d", round, got, want)
		}
	}
	cp, ok := mustCheckpoint(t, idx.chunkReader, account)
	if !ok {
		t.Fatal("no checkpoint after compactions")
	}
	if final := idx.walCompactor.finalSeq.Load(); final != seq-4 || cp.ThroughBase > final {
		t.Fatalf("finalSeq = %d, want %d; checkpoint %+v", final, seq-4, cp)
	}
}
