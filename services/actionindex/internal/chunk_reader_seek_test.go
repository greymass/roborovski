package internal

import (
	"maps"
	"slices"
	"testing"
)

type rangeLookup func(r *ChunkReader, minSeq, maxSeq uint64) ([]uint64, error)

var ascendingRangeLookups = map[string]rangeLookup{
	"account": func(r *ChunkReader, minSeq, maxSeq uint64) ([]uint64, error) {
		return r.GetWithSeqRange(1000, minSeq, maxSeq, unlimitedLimit, false)
	},
	"account stream": func(r *ChunkReader, minSeq, maxSeq uint64) ([]uint64, error) {
		var seqs []uint64
		err := r.StreamWithSeqRange(1000, minSeq, maxSeq, func(seq uint64) error {
			seqs = append(seqs, seq)
			return nil
		})
		return seqs, err
	},
	"contract action": func(r *ChunkReader, minSeq, maxSeq uint64) ([]uint64, error) {
		return r.GetContractActionWithSeqRange(1000, 2000, 3000, minSeq, maxSeq, unlimitedLimit, false)
	},
	"contract wildcard": func(r *ChunkReader, minSeq, maxSeq uint64) ([]uint64, error) {
		return r.GetContractWildcardWithSeqRange(1000, 2000, minSeq, maxSeq, unlimitedLimit, false)
	},
}

var descendingRangeLookups = map[string]rangeLookup{
	"account newest first": func(r *ChunkReader, minSeq, maxSeq uint64) ([]uint64, error) {
		return r.GetWithSeqRange(1000, minSeq, maxSeq, unlimitedLimit, true)
	},
	"contract action newest first": func(r *ChunkReader, minSeq, maxSeq uint64) ([]uint64, error) {
		return r.GetContractActionWithSeqRange(1000, 2000, 3000, minSeq, maxSeq, unlimitedLimit, true)
	},
	"contract wildcard newest first": func(r *ChunkReader, minSeq, maxSeq uint64) ([]uint64, error) {
		return r.GetContractWildcardWithSeqRange(1000, 2000, minSeq, maxSeq, unlimitedLimit, true)
	},
}

// newChunkedReader stores chunks of three sequences: 1000, 1010, 1020, then 1100, 1110, 1120 and so on.
func newChunkedReader(t *testing.T, chunks int) (*ChunkReader, []uint64) {
	t.Helper()
	db, writer, cleanup := setupTestDB(t)
	t.Cleanup(cleanup)

	var all []uint64
	for _, account := range []uint64{999, 1000, 1001} {
		for c := 1; c <= chunks; c++ {
			for i := 0; i < 3; i++ {
				seq := uint64(900 + c*100 + i*10)
				writer.AddBulk(account, 2000, 3000, seq)
				if account == 1000 {
					all = append(all, seq)
				}
			}
			if err := writer.FlushAllPartials(); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := writer.Sync(); err != nil {
		t.Fatal(err)
	}
	return NewChunkReader(db, nil), all
}

func TestSeqRangeReturnsEverySeqInRange(t *testing.T) {
	reader, all := newChunkedReader(t, 4)
	bounds := []uint64{0, 999, 1000, 1001, 1010, 1020, 1021, 1099, 1100, 1220, 1299, 1300, 1301, 1310, 1320, 1321, 5000}

	lookups := maps.Clone(ascendingRangeLookups)
	maps.Copy(lookups, descendingRangeLookups)
	for name, lookup := range lookups {
		_, newestFirst := descendingRangeLookups[name]
		t.Run(name, func(t *testing.T) {
			for _, minSeq := range bounds {
				for _, maxSeq := range bounds {
					if maxSeq < minSeq {
						continue
					}
					var want []uint64
					for _, seq := range all {
						if seq >= minSeq && seq <= maxSeq {
							want = append(want, seq)
						}
					}
					if newestFirst {
						slices.Reverse(want)
					}
					got, err := lookup(reader, minSeq, maxSeq)
					if err != nil {
						t.Fatalf("[%d, %d]: %v", minSeq, maxSeq, err)
					}
					if !slices.Equal(got, want) {
						t.Errorf("[%d, %d]: got %v, want %v", minSeq, maxSeq, got, want)
					}
				}
			}
		})
	}
}

// Every chunk read is decoded into new memory, so allocations count the chunks a lookup reads.
func TestAscendingSeqRangeAtHeadReadsNoHistory(t *testing.T) {
	const few, many = 4, 200
	short, _ := newChunkedReader(t, few)
	long, _ := newChunkedReader(t, many)

	for name, lookup := range ascendingRangeLookups {
		t.Run(name, func(t *testing.T) {
			allocs := func(r *ChunkReader, chunks int) float64 {
				lastBase := uint64(900 + chunks*100)
				return testing.AllocsPerRun(20, func() {
					if _, err := lookup(r, lastBase+1, lastBase+50); err != nil {
						t.Fatal(err)
					}
				})
			}
			a, b := allocs(short, few), allocs(long, many)
			if b > a+20 {
				t.Errorf("a range after the last chunk's first sequence took %.0f allocations with %d chunks and %.0f with %d", a, few, b, many)
			}
		})
	}
}

func TestSeqRangeFindsActionsOnlyInTheWAL(t *testing.T) {
	db, writer, cleanup := setupTestDB(t)
	defer cleanup()
	for _, account := range []uint64{999, 1001} {
		writer.AddBulk(account, 2000, 3000, 10)
	}
	if err := writer.FlushAllPartials(); err != nil {
		t.Fatal(err)
	}
	if err := writer.Sync(); err != nil {
		t.Fatal(err)
	}
	walIndex := NewWALIndex()
	walWriter := NewWALWriter(db, walIndex)
	for _, seq := range []uint64{50, 60, 70} {
		walWriter.Add(seq, 1000, 2000, 3000)
	}
	walWriter.Flush()
	reader := NewChunkReader(db, NewWALReader(walIndex))

	lookups := maps.Clone(ascendingRangeLookups)
	maps.Copy(lookups, descendingRangeLookups)
	want := map[string][]uint64{}
	for name := range ascendingRangeLookups {
		want[name] = []uint64{50, 60}
	}
	for name := range descendingRangeLookups {
		want[name] = []uint64{60, 50}
	}
	for name, lookup := range lookups {
		t.Run(name, func(t *testing.T) {
			got, err := lookup(reader, 40, 65)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, want[name]) {
				t.Errorf("got %v, want %v", got, want[name])
			}
		})
	}
}
