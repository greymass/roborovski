package internal

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/greymass/roborovski/libraries/logger"
)

const (
	countCheckpointChunks  = 1000
	countCancelCheckChunks = 256
	countSeedSegmentChunks = 100_000
	countSeedPoll          = 5 * time.Second
)

// countCheckpoint is the sum of an account's chunk counts up to and including the chunk at ThroughBase.
type countCheckpoint struct {
	Count       uint64
	ThroughBase uint64
}

func (r *ChunkReader) loadCountCheckpoint(account uint64) (countCheckpoint, bool, error) {
	val, closer, err := r.db.Get(makeCountCheckpointKey(account))
	if errors.Is(err, pebble.ErrNotFound) {
		return countCheckpoint{}, false, nil
	}
	if err != nil {
		return countCheckpoint{}, false, err
	}
	defer closer.Close()
	cp, ok := parseCountCheckpointValue(val)
	return cp, ok, nil
}

func (r *ChunkReader) saveCountCheckpoint(account uint64, cp countCheckpoint) error {
	return r.db.Set(makeCountCheckpointKey(account), makeCountCheckpointValue(cp), pebble.NoSync)
}

func (r *ChunkReader) finalChunkSeq() uint64 {
	if r.finalSeq == nil {
		return 0
	}
	return r.finalSeq()
}

func (r *ChunkReader) GetTotalCount(ctx context.Context, account uint64) (int, error) {
	// Read before the iterator opens, so a compaction in between cannot hide entries from both.
	var walSeqs []uint64
	if r.walReader != nil {
		var err error
		if walSeqs, err = r.walReader.GetEntriesForAccount(account); err != nil {
			return 0, err
		}
	}
	finalSeq := r.finalChunkSeq()

	cp, found, err := r.loadCountCheckpoint(account)
	if err != nil {
		return 0, err
	}

	prefix := makeAccountActionsPrefix(account)
	iter, err := r.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: incrementPrefix(prefix),
	})
	if err != nil {
		return 0, err
	}
	defer iter.Close()

	start := prefix
	if found {
		start = makeAccountActionsKey(account, cp.ThroughBase+1)
	}

	total := cp.Count
	chunks, newFinal := 0, 0
	var scanErr error
	for iter.SeekGE(start); iter.Valid(); iter.Next() {
		if chunks%countCancelCheckChunks == 0 {
			if scanErr = ctx.Err(); scanErr != nil {
				break
			}
		}
		chunks++
		_, baseSeq, ok := parseAccountActionsKey(iter.Key())
		if !ok {
			continue
		}
		total += chunkEntryCount(iter.Value())
		if baseSeq <= finalSeq {
			cp = countCheckpoint{Count: total, ThroughBase: baseSeq}
			newFinal++
		}
	}
	if err := iter.Error(); err != nil {
		return 0, err
	}

	if newFinal >= countCheckpointChunks {
		if err := r.saveCountCheckpoint(account, cp); err != nil {
			logger.Printf("http", "Failed to save the action count of account %d: %v", account, err)
		}
	}
	if scanErr != nil {
		return 0, scanErr
	}

	if len(walSeqs) > 0 {
		var lastSeq uint64
		if iter.Last() {
			_, baseSeq, ok := parseAccountActionsKey(iter.Key())
			if !ok {
				return 0, ErrChunkCorrupt
			}
			chunk, err := DecodeLeanChunk(baseSeq, iter.Value())
			if err != nil {
				return 0, err
			}
			lastSeq = chunk.Seqs[len(chunk.Seqs)-1]
		}
		if err := iter.Error(); err != nil {
			return 0, err
		}
		for _, seq := range walSeqs {
			if seq > lastSeq {
				total++
			}
		}
	}

	return int(total), nil
}

func chunkEntryCount(val []byte) uint64 {
	if len(val) < LeanChunkHeaderSize {
		return 0
	}
	return uint64(binary.LittleEndian.Uint32(val[0:4]))
}

// countSeeder writes the first checkpoint of every account large enough to need one, once per database.
type countSeeder struct {
	reader  *ChunkReader
	poll    time.Duration
	segment int
	cancel  context.CancelFunc
	done    chan struct{}
}

func (s *countSeeder) Start() {
	if s.cancel != nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	s.done = make(chan struct{})
	go func() {
		defer close(s.done)
		if err := s.run(ctx); err != nil && ctx.Err() == nil {
			logger.Printf("sync", "Account count checkpoints stopped, resuming at the next start: %v", err)
		}
	}()
}

func (s *countSeeder) Stop() {
	if s.cancel == nil {
		return
	}
	s.cancel()
	<-s.done
	s.cancel = nil
}

func (s *countSeeder) run(ctx context.Context) error {
	account, err := s.reader.loadCountSeedCursor()
	if err != nil || account == math.MaxUint64 {
		return err
	}

	// finalSeq stays 0 on a read-only database, which must not be written.
	for s.reader.finalChunkSeq() == 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.poll):
		}
	}

	started := time.Now()
	logger.Printf("sync", "Writing account count checkpoints in the background")
	seed := countSeed{next: makeAccountActionsPrefix(account), account: account}
	for !seed.finished {
		if err := s.reader.seedCountSegment(ctx, &seed, s.segment); err != nil {
			return err
		}
		cursor := seed.account
		if seed.finished {
			cursor = math.MaxUint64
		}
		if err := s.reader.saveCountSeedCursor(cursor); err != nil {
			return err
		}
	}
	logger.Printf("sync", "Wrote %d account count checkpoints from %d chunks in %v",
		seed.saved, seed.scanned, time.Since(started).Round(time.Second))
	return nil
}

type countSeed struct {
	next     []byte
	account  uint64
	cp       countCheckpoint
	chunks   int
	saved    int
	scanned  int
	finished bool
}

// seedCountSegment reads a bounded run of chunks, so no iterator pins old tables for the whole pass.
func (r *ChunkReader) seedCountSegment(ctx context.Context, s *countSeed, limit int) error {
	finalSeq := r.finalChunkSeq()
	iter, err := r.db.NewIter(&pebble.IterOptions{
		LowerBound: s.next,
		UpperBound: []byte{PrefixAccountActions + 1},
	})
	if err != nil {
		return err
	}
	defer iter.Close()

	flush := func() error {
		if s.chunks < countCheckpointChunks {
			return nil
		}
		s.saved++
		return r.saveCountCheckpoint(s.account, s.cp)
	}

	n := 0
	for iter.First(); iter.Valid(); iter.Next() {
		if n == limit {
			s.next = bytes.Clone(iter.Key())
			return nil
		}
		if n%countCancelCheckChunks == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		n++
		s.scanned++
		account, baseSeq, ok := parseAccountActionsKey(iter.Key())
		if !ok {
			continue
		}
		if account != s.account {
			if err := flush(); err != nil {
				return err
			}
			s.account, s.cp, s.chunks = account, countCheckpoint{}, 0
		}
		if baseSeq <= finalSeq {
			s.cp.Count += chunkEntryCount(iter.Value())
			s.cp.ThroughBase = baseSeq
			s.chunks++
		}
	}
	if err := iter.Error(); err != nil {
		return err
	}
	s.finished = true
	return flush()
}

func (r *ChunkReader) loadCountSeedCursor() (uint64, error) {
	val, closer, err := r.db.Get([]byte{PrefixCountCheckpoint})
	if errors.Is(err, pebble.ErrNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	defer closer.Close()
	if len(val) != 8 {
		return 0, nil
	}
	return binary.BigEndian.Uint64(val), nil
}

func (r *ChunkReader) saveCountSeedCursor(account uint64) error {
	return r.db.Set([]byte{PrefixCountCheckpoint}, binary.BigEndian.AppendUint64(nil, account), pebble.NoSync)
}
