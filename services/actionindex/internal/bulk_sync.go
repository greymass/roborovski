package internal

import (
	"cmp"
	"fmt"
	"math"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/cockroachdb/pebble/v2"
	"github.com/greymass/roborovski/libraries/logger"
)

type Entry struct {
	Account   uint64
	Contract  uint64
	Action    uint64
	GlobalSeq uint64
}

const bulkBufferStartCap = 1_000_000

type Buffer struct {
	mu sync.Mutex

	bufferA []Entry
	bufferB []Entry
	active  *[]Entry

	merging      atomic.Bool
	mergeDone    chan struct{}
	mergeErr     error
	lastMergeLen int

	db *pebble.DB
}

func NewBuffer(db *pebble.DB) *Buffer {
	b := &Buffer{
		bufferA: make([]Entry, 0, bulkBufferStartCap),
		bufferB: make([]Entry, 0, bulkBufferStartCap),
		db:      db,
	}
	b.active = &b.bufferA
	return b
}

func (b *Buffer) Add(entries []ActionEntry) {
	b.mu.Lock()
	for i := range entries {
		e := &entries[i]
		*b.active = append(*b.active, Entry{
			Account:   e.Account,
			Contract:  e.Contract,
			Action:    e.Action,
			GlobalSeq: e.GlobalSeq,
		})
	}
	b.mu.Unlock()
}

func (b *Buffer) Len() int {
	b.mu.Lock()
	n := len(*b.active)
	b.mu.Unlock()
	return n
}

func (b *Buffer) SwapAndMerge() error {
	if err := b.waitForPreviousMerge(); err != nil {
		return err
	}

	b.mu.Lock()
	toMerge := b.active
	if b.active == &b.bufferA {
		b.active = &b.bufferB
	} else {
		b.active = &b.bufferA
	}
	b.mu.Unlock()

	if len(*toMerge) == 0 {
		return nil
	}

	b.merging.Store(true)
	b.mergeDone = make(chan struct{})
	b.lastMergeLen = len(*toMerge)

	go func() {
		defer close(b.mergeDone)
		defer b.merging.Store(false)

		b.mergeErr = b.doMerge(*toMerge)

		*toMerge = (*toMerge)[:0]
	}()

	return nil
}

func (b *Buffer) SwapAndMergeSync() (MergeStats, error) {
	if err := b.waitForPreviousMerge(); err != nil {
		return MergeStats{}, err
	}

	b.mu.Lock()
	toMerge := b.active
	if b.active == &b.bufferA {
		b.active = &b.bufferB
	} else {
		b.active = &b.bufferA
	}
	b.mu.Unlock()

	if len(*toMerge) == 0 {
		return MergeStats{}, nil
	}

	stats, err := b.doMergeWithStats(*toMerge)

	*toMerge = (*toMerge)[:0]

	return stats, err
}

func (b *Buffer) waitForPreviousMerge() error {
	if b.mergeDone != nil {
		<-b.mergeDone
		b.mergeDone = nil
		if b.mergeErr != nil {
			err := b.mergeErr
			b.mergeErr = nil
			return err
		}
	}
	return nil
}

func (b *Buffer) WaitForMerge() error {
	return b.waitForPreviousMerge()
}

// Release drops both backing arrays after the last merge; call it only after WaitForMerge.
func (b *Buffer) Release() {
	b.mu.Lock()
	pending := *b.active
	b.bufferA = append(make([]Entry, 0, max(bulkBufferStartCap, len(pending))), pending...)
	b.bufferB = make([]Entry, 0, bulkBufferStartCap)
	b.active = &b.bufferA
	b.mu.Unlock()
}

func (b *Buffer) IsMerging() bool {
	return b.merging.Load()
}

func (b *Buffer) doMerge(entries []Entry) error {
	_, err := b.doMergeWithStats(entries)
	return err
}

func (b *Buffer) doMergeWithStats(entries []Entry) (MergeStats, error) {
	merger := &Merger{
		db: b.db,
	}
	return merger.MergeEntries(entries)
}

func (b *Buffer) Close() error {
	return b.waitForPreviousMerge()
}

type Merger struct {
	db *pebble.DB
}

func (m *Merger) MergeEntries(entries []Entry) (MergeStats, error) {
	var stats MergeStats
	stats.EntriesProcessed = len(entries)

	if len(entries) == 0 {
		return stats, nil
	}
	if len(entries) > math.MaxInt32 {
		return stats, fmt.Errorf("merge of %d entries exceeds int32 indices", len(entries))
	}

	allChunks, stats := buildMergeChunks(entries, runtime.GOMAXPROCS(0))

	if err := m.writeChunks(allChunks); err != nil {
		return stats, err
	}

	for _, chunk := range allChunks {
		stats.BytesWritten += int64(len(chunk.Encoded))
	}

	return stats, nil
}

func (m *Merger) writeChunks(chunks []ChunkToWrite) error {
	if len(chunks) == 0 {
		return nil
	}

	batch := m.db.NewBatch()
	defer batch.Close()

	for _, chunk := range chunks {
		key := chunk.MakeKey()
		if err := batch.Set(key, chunk.Encoded, nil); err != nil {
			return err
		}
	}

	return batch.Commit(pebble.NoSync)
}

const (
	mergeBucketBits = 12
	mergeBuckets    = 1 << mergeBucketBits
)

func mergeBucket(account uint64) int {
	return int((account * 0x9E3779B97F4A7C15) >> (64 - mergeBucketBits))
}

func buildMergeChunks(entries []Entry, workers int) ([]ChunkToWrite, MergeStats) {
	workers = max(workers, 1)
	perm, bucketStart := partitionByAccount(entries, workers)

	order := make([]int, mergeBuckets)
	for b := range order {
		order[b] = b
	}
	slices.SortFunc(order, func(a, b int) int {
		return cmp.Compare(bucketStart[b+1]-bucketStart[b], bucketStart[a+1]-bucketStart[a])
	})

	mergeWorkers := make([]*mergeWorker, workers)
	var next atomic.Int32
	var wg sync.WaitGroup
	for i := range mergeWorkers {
		w := &mergeWorker{entries: entries}
		mergeWorkers[i] = w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				k := int(next.Add(1)) - 1
				if k >= mergeBuckets {
					return
				}
				b := order[k]
				if lo, hi := bucketStart[b], bucketStart[b+1]; lo < hi {
					w.groupBucket(perm[lo:hi])
				}
			}
		}()
	}
	wg.Wait()

	total := 0
	for _, w := range mergeWorkers {
		total += len(w.chunks)
	}
	allChunks := make([]ChunkToWrite, 0, total)
	for _, w := range mergeWorkers {
		allChunks = append(allChunks, w.chunks...)
	}

	stats := MergeStats{EntriesProcessed: len(entries), ChunksWritten: len(allChunks)}
	for i := range allChunks {
		switch allChunks[i].IndexType {
		case PrefixAccountActions:
			stats.AllActionsChunks++
		case PrefixContractAction:
			stats.ContractActionChunks++
		case PrefixContractWildcard:
			stats.ContractWildcardChunks++
		}
	}

	return allChunks, stats
}

// partitionByAccount returns entry indices grouped by account bucket, ascending within each bucket.
func partitionByAccount(entries []Entry, workers int) (perm []int32, bucketStart []int32) {
	stripe := (len(entries) + workers - 1) / workers
	offsets := make([][]int32, workers)
	var wg sync.WaitGroup
	for w := range workers {
		lo, hi := min(w*stripe, len(entries)), min((w+1)*stripe, len(entries))
		counts := make([]int32, mergeBuckets)
		offsets[w] = counts
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := lo; i < hi; i++ {
				counts[mergeBucket(entries[i].Account)]++
			}
		}()
	}
	wg.Wait()

	bucketStart = make([]int32, mergeBuckets+1)
	var off int32
	for b := range mergeBuckets {
		bucketStart[b] = off
		for w := range workers {
			n := offsets[w][b]
			offsets[w][b] = off
			off += n
		}
	}
	bucketStart[mergeBuckets] = off

	perm = make([]int32, len(entries))
	for w := range workers {
		lo, hi := min(w*stripe, len(entries)), min((w+1)*stripe, len(entries))
		next := offsets[w]
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := lo; i < hi; i++ {
				b := mergeBucket(entries[i].Account)
				perm[next[b]] = int32(i)
				next[b]++
			}
		}()
	}
	wg.Wait()

	return perm, bucketStart
}

type mergeWorker struct {
	entries []Entry

	accounts        keyTable
	contractActions keyTable
	contracts       keyTable

	accountID    []int32
	accountStart []int32
	accountNext  []int32
	grouped      []int32

	seqs     []uint64
	caID     []int32
	cwID     []int32
	keyStart []int32
	keyNext  []int32
	keySeqs  []uint64

	chunks []ChunkToWrite
}

func (w *mergeWorker) groupBucket(idxs []int32) {
	w.accounts.reset()
	w.accountID = resize(w.accountID, len(idxs))
	for j, i := range idxs {
		w.accountID[j] = w.accounts.lookup(w.entries[i].Account, 0)
	}

	n := w.accounts.len()
	w.accountStart, w.accountNext = groupOffsets(w.accountStart, w.accountNext, w.accountID, n)
	w.grouped = resize(w.grouped, len(idxs))
	for j, id := range w.accountID {
		w.grouped[w.accountNext[id]] = idxs[j]
		w.accountNext[id]++
	}

	for a := range n {
		w.buildAccount(w.accounts.keysA[a], w.grouped[w.accountStart[a]:w.accountStart[a+1]])
	}
}

func (w *mergeWorker) buildAccount(account uint64, idxs []int32) {
	w.contractActions.reset()
	w.contracts.reset()
	w.seqs = resize(w.seqs, len(idxs))
	w.caID = resize(w.caID, len(idxs))
	w.cwID = resize(w.cwID, len(idxs))
	for j, i := range idxs {
		e := &w.entries[i]
		w.seqs[j] = e.GlobalSeq
		w.caID[j] = w.contractActions.lookup(e.Contract, e.Action)
		w.cwID[j] = w.contracts.lookup(e.Contract, 0)
	}

	w.emitByKey(PrefixContractAction, account, &w.contractActions, w.caID)
	w.emitByKey(PrefixContractWildcard, account, &w.contracts, w.cwID)
	// Last, because emit may sort w.seqs in place.
	w.emit(PrefixAccountActions, account, 0, 0, w.seqs)
}

func (w *mergeWorker) emitByKey(indexType byte, account uint64, keys *keyTable, ids []int32) {
	n := keys.len()
	w.keyStart, w.keyNext = groupOffsets(w.keyStart, w.keyNext, ids, n)
	w.keySeqs = resize(w.keySeqs, len(ids))
	for j, id := range ids {
		w.keySeqs[w.keyNext[id]] = w.seqs[j]
		w.keyNext[id]++
	}

	for k := range n {
		w.emit(indexType, account, keys.keysA[k], keys.keysB[k], w.keySeqs[w.keyStart[k]:w.keyStart[k+1]])
	}
}

func (w *mergeWorker) emit(indexType byte, account, contract, action uint64, seqs []uint64) {
	if !slices.IsSorted(seqs) {
		slices.Sort(seqs)
	}
	for len(seqs) > 0 {
		n := min(len(seqs), ChunkSize)
		encoded, _ := EncodeLeanChunk(seqs[0], seqs[:n])
		w.chunks = append(w.chunks, ChunkToWrite{
			IndexType: indexType,
			Account:   account,
			Contract:  contract,
			Action:    action,
			BaseSeq:   seqs[0],
			Encoded:   encoded,
		})
		seqs = seqs[n:]
	}
}

func groupOffsets(starts, next, ids []int32, n int) ([]int32, []int32) {
	starts = resize(starts, n+1)
	clear(starts)
	for _, id := range ids {
		starts[id+1]++
	}
	for k := 1; k <= n; k++ {
		starts[k] += starts[k-1]
	}
	next = append(next[:0], starts[:n]...)
	return starts, next
}

func resize[T any](s []T, n int) []T {
	if cap(s) < n {
		return make([]T, n)
	}
	return s[:n]
}

// keyTable assigns dense ids to (a, b) keys in first-seen order; a generation stamp makes reset O(1).
type keyTable struct {
	slotA   []uint64
	slotB   []uint64
	slotID  []int32
	slotGen []uint32
	gen     uint32

	keysA []uint64
	keysB []uint64
}

func (t *keyTable) reset() {
	t.gen++
	if t.gen == 0 {
		clear(t.slotGen)
		t.gen = 1
	}
	t.keysA = t.keysA[:0]
	t.keysB = t.keysB[:0]
}

func (t *keyTable) len() int {
	return len(t.keysA)
}

func (t *keyTable) lookup(a, b uint64) int32 {
	if 2*(len(t.keysA)+1) > len(t.slotGen) {
		t.grow()
	}
	mask := uint64(len(t.slotGen) - 1)
	for s := keyHash(a, b) & mask; ; s = (s + 1) & mask {
		if t.slotGen[s] != t.gen {
			id := int32(len(t.keysA))
			t.slotA[s], t.slotB[s], t.slotID[s], t.slotGen[s] = a, b, id, t.gen
			t.keysA = append(t.keysA, a)
			t.keysB = append(t.keysB, b)
			return id
		}
		if t.slotA[s] == a && t.slotB[s] == b {
			return t.slotID[s]
		}
	}
}

func (t *keyTable) grow() {
	size := max(64, 2*len(t.slotGen))
	t.slotA = make([]uint64, size)
	t.slotB = make([]uint64, size)
	t.slotID = make([]int32, size)
	t.slotGen = make([]uint32, size)
	t.gen = 1
	mask := uint64(size - 1)
	for id := range t.keysA {
		a, b := t.keysA[id], t.keysB[id]
		s := keyHash(a, b) & mask
		for t.slotGen[s] == t.gen {
			s = (s + 1) & mask
		}
		t.slotA[s], t.slotB[s], t.slotID[s], t.slotGen[s] = a, b, int32(id), t.gen
	}
}

func keyHash(a, b uint64) uint64 {
	h := a*0x9E3779B97F4A7C15 ^ b
	h ^= h >> 33
	h *= 0xFF51AFD7ED558CCD
	h ^= h >> 33
	return h
}

type ChunkToWrite struct {
	IndexType byte
	Account   uint64
	Contract  uint64
	Action    uint64
	BaseSeq   uint64
	Encoded   []byte
}

func (c *ChunkToWrite) MakeKey() []byte {
	switch c.IndexType {
	case PrefixAccountActions:
		return makeAccountActionsKey(c.Account, c.BaseSeq)
	case PrefixContractAction:
		return makeContractActionKey(c.Account, c.Contract, c.Action, c.BaseSeq)
	case PrefixContractWildcard:
		return makeContractWildcardKey(c.Account, c.Contract, c.BaseSeq)
	default:
		panic(fmt.Sprintf("unknown index type: %d", c.IndexType))
	}
}

type MergeStats struct {
	EntriesProcessed       int
	ChunksWritten          int
	AllActionsChunks       int
	ContractActionChunks   int
	ContractWildcardChunks int
	BytesWritten           int64
}

func (s *MergeStats) LogStats() {
	if s.EntriesProcessed == 0 {
		return
	}

	entryStr := logger.FormatCount(int64(s.EntriesProcessed))

	logger.Printf("debug-timing", "merge Entries=%s | Chunks=%d [AA:%d CA:%d CW:%d] | Bytes=%s",
		entryStr,
		s.ChunksWritten,
		s.AllActionsChunks,
		s.ContractActionChunks,
		s.ContractWildcardChunks,
		logger.FormatBytes(s.BytesWritten),
	)
}
