package internal

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"sort"

	"github.com/cockroachdb/pebble/v2"
)

type ChunkReader struct {
	db        *pebble.DB
	walReader *WALReader

	// finalSeq returns the sequence at or below which stored chunks no longer change.
	finalSeq func() uint64
}

func NewChunkReader(db *pebble.DB, walReader *WALReader) *ChunkReader {
	return &ChunkReader{
		db:        db,
		walReader: walReader,
	}
}

func (r *ChunkReader) GetLastN(account uint64, n int) ([]uint64, error) {
	wal := r.walForAccount(account)
	prefix := makeAccountActionsPrefix(account)
	upperBound := incrementPrefix(prefix)

	iter, err := r.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upperBound,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var seqs []uint64

	for iter.Last(); iter.Valid() && len(seqs) < n; iter.Prev() {
		_, baseSeq, ok := parseAccountActionsKey(iter.Key())
		if !ok {
			continue
		}
		chunk, err := DecodeLeanChunk(baseSeq, iter.Value())
		if err != nil {
			continue
		}

		needed := n - len(seqs)
		start := len(chunk.Seqs) - needed
		if start < 0 {
			start = 0
		}
		seqs = append(chunk.Seqs[start:], seqs...)
	}

	if len(wal) > 0 {
		seqs = mergeAndDedupe(seqs, wal)
		if len(seqs) > n {
			seqs = seqs[len(seqs)-n:]
		}
	}

	return seqs, iter.Error()
}

func (r *ChunkReader) GetFirstN(account uint64, n int) ([]uint64, error) {
	wal := r.walForAccount(account)
	prefix := makeAccountActionsPrefix(account)
	upperBound := incrementPrefix(prefix)

	iter, err := r.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upperBound,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var seqs []uint64

	for iter.First(); iter.Valid() && len(seqs) < n; iter.Next() {
		_, baseSeq, ok := parseAccountActionsKey(iter.Key())
		if !ok {
			continue
		}
		chunk, err := DecodeLeanChunk(baseSeq, iter.Value())
		if err != nil {
			continue
		}

		needed := n - len(seqs)
		end := needed
		if end > len(chunk.Seqs) {
			end = len(chunk.Seqs)
		}
		seqs = append(seqs, chunk.Seqs[:end]...)
	}

	if len(wal) > 0 {
		seqs = mergeAndDedupe(seqs, wal)
		if len(seqs) > n {
			seqs = seqs[:n]
		}
	}

	return seqs, iter.Error()
}

func (r *ChunkReader) GetFromCursor(account uint64, cursorSeq uint64, limit int, descending bool) ([]uint64, error) {
	return r.GetFromCursorWithSeqRange(account, cursorSeq, 0, 0, limit, descending)
}

func (r *ChunkReader) GetFromCursorWithSeqRange(account uint64, cursorSeq uint64, minSeq, maxSeq uint64, limit int, descending bool) ([]uint64, error) {
	minSeq, maxSeq, ok := rangePastCursor(cursorSeq, minSeq, maxSeq, descending)
	if !ok {
		return nil, nil
	}
	return r.GetWithSeqRange(account, minSeq, maxSeq, limit, descending)
}

func (r *ChunkReader) GetContractActionLastN(account, contract, action uint64, n int) ([]uint64, error) {
	wal := r.walForContractAction(account, contract, action)
	prefix := makeContractActionPrefix(account, contract, action)
	upperBound := incrementPrefix(prefix)

	iter, err := r.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upperBound,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var seqs []uint64

	for iter.Last(); iter.Valid() && len(seqs) < n; iter.Prev() {
		_, _, _, baseSeq, ok := parseContractActionKey(iter.Key())
		if !ok {
			continue
		}
		chunk, err := DecodeLeanChunk(baseSeq, iter.Value())
		if err != nil {
			continue
		}

		needed := n - len(seqs)
		start := len(chunk.Seqs) - needed
		if start < 0 {
			start = 0
		}
		seqs = append(chunk.Seqs[start:], seqs...)
	}

	if len(wal) > 0 {
		seqs = mergeAndDedupe(seqs, wal)
		if len(seqs) > n {
			seqs = seqs[len(seqs)-n:]
		}
	}

	return seqs, iter.Error()
}

func (r *ChunkReader) GetContractActionFirstN(account, contract, action uint64, n int) ([]uint64, error) {
	wal := r.walForContractAction(account, contract, action)
	prefix := makeContractActionPrefix(account, contract, action)
	upperBound := incrementPrefix(prefix)

	iter, err := r.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upperBound,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var seqs []uint64

	for iter.First(); iter.Valid() && len(seqs) < n; iter.Next() {
		_, _, _, baseSeq, ok := parseContractActionKey(iter.Key())
		if !ok {
			continue
		}
		chunk, err := DecodeLeanChunk(baseSeq, iter.Value())
		if err != nil {
			continue
		}

		needed := n - len(seqs)
		end := needed
		if end > len(chunk.Seqs) {
			end = len(chunk.Seqs)
		}
		seqs = append(seqs, chunk.Seqs[:end]...)
	}

	if len(wal) > 0 {
		seqs = mergeAndDedupe(seqs, wal)
		if len(seqs) > n {
			seqs = seqs[:n]
		}
	}

	return seqs, iter.Error()
}

func (r *ChunkReader) GetContractWildcardLastN(account, contract uint64, n int) ([]uint64, error) {
	wal := r.walForContractWildcard(account, contract)
	prefix := makeContractWildcardPrefix(account, contract)
	upperBound := incrementPrefix(prefix)

	iter, err := r.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upperBound,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var seqs []uint64

	for iter.Last(); iter.Valid() && len(seqs) < n; iter.Prev() {
		_, _, baseSeq, ok := parseContractWildcardKey(iter.Key())
		if !ok {
			continue
		}
		chunk, err := DecodeLeanChunk(baseSeq, iter.Value())
		if err != nil {
			continue
		}

		needed := n - len(seqs)
		start := len(chunk.Seqs) - needed
		if start < 0 {
			start = 0
		}
		seqs = append(chunk.Seqs[start:], seqs...)
	}

	if len(wal) > 0 {
		seqs = mergeAndDedupe(seqs, wal)
		if len(seqs) > n {
			seqs = seqs[len(seqs)-n:]
		}
	}

	return seqs, iter.Error()
}

func (r *ChunkReader) GetContractWildcardFirstN(account, contract uint64, n int) ([]uint64, error) {
	wal := r.walForContractWildcard(account, contract)
	prefix := makeContractWildcardPrefix(account, contract)
	upperBound := incrementPrefix(prefix)

	iter, err := r.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: upperBound,
	})
	if err != nil {
		return nil, err
	}
	defer iter.Close()

	var seqs []uint64

	for iter.First(); iter.Valid() && len(seqs) < n; iter.Next() {
		_, _, baseSeq, ok := parseContractWildcardKey(iter.Key())
		if !ok {
			continue
		}
		chunk, err := DecodeLeanChunk(baseSeq, iter.Value())
		if err != nil {
			continue
		}

		needed := n - len(seqs)
		end := needed
		if end > len(chunk.Seqs) {
			end = len(chunk.Seqs)
		}
		seqs = append(seqs, chunk.Seqs[:end]...)
	}

	if len(wal) > 0 {
		seqs = mergeAndDedupe(seqs, wal)
		if len(seqs) > n {
			seqs = seqs[:n]
		}
	}

	return seqs, iter.Error()
}

func (r *ChunkReader) GetContractActionFromCursor(account, contract, action, cursorSeq uint64, limit int, descending bool) ([]uint64, error) {
	return r.GetContractActionFromCursorWithSeqRange(account, contract, action, cursorSeq, 0, 0, limit, descending)
}

func (r *ChunkReader) GetContractActionFromCursorWithSeqRange(account, contract, action, cursorSeq uint64, minSeq, maxSeq uint64, limit int, descending bool) ([]uint64, error) {
	minSeq, maxSeq, ok := rangePastCursor(cursorSeq, minSeq, maxSeq, descending)
	if !ok {
		return nil, nil
	}
	return r.GetContractActionWithSeqRange(account, contract, action, minSeq, maxSeq, limit, descending)
}

func (r *ChunkReader) GetContractWildcardFromCursor(account, contract, cursorSeq uint64, limit int, descending bool) ([]uint64, error) {
	return r.GetContractWildcardFromCursorWithSeqRange(account, contract, cursorSeq, 0, 0, limit, descending)
}

func (r *ChunkReader) GetContractWildcardFromCursorWithSeqRange(account, contract, cursorSeq uint64, minSeq, maxSeq uint64, limit int, descending bool) ([]uint64, error) {
	minSeq, maxSeq, ok := rangePastCursor(cursorSeq, minSeq, maxSeq, descending)
	if !ok {
		return nil, nil
	}
	return r.GetContractWildcardWithSeqRange(account, contract, minSeq, maxSeq, limit, descending)
}

func (r *ChunkReader) GetWithSeqRange(account uint64, minSeq, maxSeq uint64, limit int, descending bool) ([]uint64, error) {
	wal := r.walForAccount(account)
	return r.seqRange(makeAccountActionsPrefix(account), wal, minSeq, maxSeq, limit, descending)
}

// StreamWithSeqRange iterates through sequences in the range and calls the callback for each.
// This avoids collecting all sequences in memory before processing.
func (r *ChunkReader) StreamWithSeqRange(account uint64, minSeq, maxSeq uint64, callback func(seq uint64) error) error {
	wal := r.walForAccount(account)
	next := minSeq
	var callbackErr error
	send := func(seqs []uint64) bool {
		for _, seq := range seqs {
			if seq < next || seq > maxSeq {
				continue
			}
			if callbackErr = callback(seq); callbackErr != nil {
				return false
			}
			next = seq + 1
		}
		return true
	}
	if err := r.eachChunkInRange(makeAccountActionsPrefix(account), minSeq, maxSeq, false, send); err != nil {
		return err
	}
	if callbackErr == nil {
		send(wal)
	}
	return callbackErr
}

func (r *ChunkReader) GetContractActionWithSeqRange(account, contract, action uint64, minSeq, maxSeq uint64, limit int, descending bool) ([]uint64, error) {
	wal := r.walForContractAction(account, contract, action)
	return r.seqRange(makeContractActionPrefix(account, contract, action), wal, minSeq, maxSeq, limit, descending)
}

func (r *ChunkReader) GetContractWildcardWithSeqRange(account, contract uint64, minSeq, maxSeq uint64, limit int, descending bool) ([]uint64, error) {
	wal := r.walForContractWildcard(account, contract)
	return r.seqRange(makeContractWildcardPrefix(account, contract), wal, minSeq, maxSeq, limit, descending)
}

// seqRange returns up to limit sequences in [minSeq, maxSeq] from the chunks under prefix and the given WAL entries.
func (r *ChunkReader) seqRange(prefix []byte, wal []uint64, minSeq, maxSeq uint64, limit int, descending bool) ([]uint64, error) {
	var seqs []uint64
	collect := func(chunk []uint64) bool {
		for i := range chunk {
			seq := chunk[i]
			if descending {
				seq = chunk[len(chunk)-1-i]
			}
			if seq >= minSeq && seq <= maxSeq {
				seqs = append(seqs, seq)
				if len(seqs) >= limit {
					return false
				}
			}
		}
		return true
	}
	if err := r.eachChunkInRange(prefix, minSeq, maxSeq, descending, collect); err != nil {
		return nil, err
	}

	var recent []uint64
	for _, seq := range wal {
		if seq >= minSeq && seq <= maxSeq {
			recent = append(recent, seq)
		}
	}
	if len(recent) == 0 {
		return seqs, nil
	}
	seqs = mergeAndDedupe(seqs, recent)
	if descending {
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] > seqs[j] })
	}
	if len(seqs) > limit {
		seqs = seqs[:limit]
	}
	return seqs, nil
}

// eachChunkInRange calls visit with each chunk that can hold a sequence in [minSeq, maxSeq], until visit returns false.
func (r *ChunkReader) eachChunkInRange(prefix []byte, minSeq, maxSeq uint64, descending bool, visit func(seqs []uint64) bool) error {
	iter, err := r.db.NewIter(&pebble.IterOptions{LowerBound: prefix, UpperBound: incrementPrefix(prefix)})
	if err != nil {
		return err
	}
	defer iter.Close()

	start, step := minSeq, iter.Next
	if descending {
		start, step = maxSeq, iter.Prev
	}
	seekKey := binary.BigEndian.AppendUint64(slices.Clone(prefix), start)
	if !seekAtOrBelow(iter, seekKey) && !descending {
		iter.First()
	}

	for ; iter.Valid(); step() {
		key := iter.Key()
		if len(key) != len(seekKey) {
			continue
		}
		chunk, err := DecodeLeanChunk(binary.BigEndian.Uint64(key[len(prefix):]), iter.Value())
		if err != nil {
			continue
		}
		if descending && chunk.Seqs[len(chunk.Seqs)-1] < minSeq || !descending && chunk.BaseSeq > maxSeq {
			break
		}
		if !visit(chunk.Seqs) {
			break
		}
	}
	return iter.Error()
}

// rangePastCursor narrows [minSeq, maxSeq] to the sequences after the cursor in the order of travel; a maxSeq of 0 has no upper end.
func rangePastCursor(cursorSeq, minSeq, maxSeq uint64, descending bool) (uint64, uint64, bool) {
	if maxSeq == 0 {
		maxSeq = math.MaxUint64
	}
	if descending {
		if cursorSeq == 0 {
			return 0, 0, false
		}
		maxSeq = min(maxSeq, cursorSeq-1)
	} else {
		if cursorSeq == math.MaxUint64 {
			return 0, 0, false
		}
		minSeq = max(minSeq, cursorSeq+1)
	}
	return minSeq, maxSeq, minSeq <= maxSeq
}

// The WAL must be read before the chunks are opened: compaction moves entries from it into chunks an open iterator cannot see.
func (r *ChunkReader) walForAccount(account uint64) []uint64 {
	if r.walReader == nil {
		return nil
	}
	seqs, _ := r.walReader.GetEntriesForAccount(account)
	return seqs
}

func (r *ChunkReader) walForContractAction(account, contract, action uint64) []uint64 {
	if r.walReader == nil {
		return nil
	}
	seqs, _ := r.walReader.GetEntriesForContractAction(account, contract, action)
	return seqs
}

func (r *ChunkReader) walForContractWildcard(account, contract uint64) []uint64 {
	if r.walReader == nil {
		return nil
	}
	seqs, _ := r.walReader.GetEntriesForContractWildcard(account, contract)
	return seqs
}

// seekAtOrBelow moves iter to the last chunk that starts at or below seekKey, and reports false when there is none.
func seekAtOrBelow(iter *pebble.Iterator, seekKey []byte) bool {
	if !iter.SeekGE(seekKey) {
		return iter.Last()
	}
	return bytes.Equal(iter.Key(), seekKey) || iter.Prev()
}

func incrementPrefix(prefix []byte) []byte {
	result := make([]byte, len(prefix))
	copy(result, prefix)

	for i := len(result) - 1; i >= 0; i-- {
		if result[i] < 0xFF {
			result[i]++
			return result
		}
		result[i] = 0
	}

	return append(result, 0)
}

func mergeAndDedupe(a, b []uint64) []uint64 {
	if len(a) == 0 {
		return b
	}
	if len(b) == 0 {
		return a
	}

	seen := make(map[uint64]struct{}, len(a)+len(b))
	result := make([]uint64, 0, len(a)+len(b))

	for _, v := range a {
		if _, ok := seen[v]; !ok {
			seen[v] = struct{}{}
			result = append(result, v)
		}
	}
	for _, v := range b {
		if _, ok := seen[v]; !ok {
			seen[v] = struct{}{}
			result = append(result, v)
		}
	}

	sort.Slice(result, func(i, j int) bool { return result[i] < result[j] })

	return result
}
