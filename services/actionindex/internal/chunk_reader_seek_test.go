package internal

import (
	"maps"
	"math"
	"slices"
	"testing"
	"time"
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

type cursorLookup func(r *ChunkReader, cursor, minSeq, maxSeq uint64, limit int, descending bool) ([]uint64, error)

var cursorLookups = map[string]cursorLookup{
	"account": func(r *ChunkReader, cursor, minSeq, maxSeq uint64, limit int, descending bool) ([]uint64, error) {
		return r.GetFromCursorWithSeqRange(1000, cursor, minSeq, maxSeq, limit, descending)
	},
	"contract action": func(r *ChunkReader, cursor, minSeq, maxSeq uint64, limit int, descending bool) ([]uint64, error) {
		return r.GetContractActionFromCursorWithSeqRange(1000, 2000, 3000, cursor, minSeq, maxSeq, limit, descending)
	},
	"contract wildcard": func(r *ChunkReader, cursor, minSeq, maxSeq uint64, limit int, descending bool) ([]uint64, error) {
		return r.GetContractWildcardFromCursorWithSeqRange(1000, 2000, cursor, minSeq, maxSeq, limit, descending)
	},
}

func TestCursorPagesSkipNothing(t *testing.T) {
	stored, all := newChunkedReader(t, 4)
	walIndex := NewWALIndex()
	for seq := uint64(1330); seq <= 1390; seq += 10 {
		walIndex.Add(WALEntry{GlobalSeq: seq, Account: 1000, Contract: 2000, Action: 3000})
		all = append(all, seq)
	}
	reader := NewChunkReader(stored.db, NewWALReader(walIndex))

	cursors := []uint64{0, 5, 1000, 1005, 1010, 1020, 1050, 1100, 1215, 1220, 1300, 1320, 1325, 1330, 1345, 1390, 5000}
	ranges := [][2]uint64{{0, 0}, {1, 5000}, {1010, 1310}, {1115, 1365}, {1220, 1220}, {1335, 1385}}
	for name, lookup := range cursorLookups {
		t.Run(name, func(t *testing.T) {
			for _, cursor := range cursors {
				for _, rng := range ranges {
					for _, limit := range []int{1, 2, 5, 100} {
						for _, descending := range []bool{false, true} {
							maxSeq := rng[1]
							if maxSeq == 0 {
								maxSeq = math.MaxUint64
							}
							var want []uint64
							for _, seq := range all {
								if seq >= rng[0] && seq <= maxSeq && ((descending && seq < cursor) || (!descending && seq > cursor)) {
									want = append(want, seq)
								}
							}
							if descending {
								slices.Reverse(want)
							}
							want = want[:min(limit, len(want))]
							got, err := lookup(reader, cursor, rng[0], rng[1], limit, descending)
							if err != nil {
								t.Fatal(err)
							}
							if !slices.Equal(got, want) {
								t.Errorf("cursor %d range %v limit %d descending %v: got %v, want %v", cursor, rng, limit, descending, got, want)
							}
						}
					}
				}
			}
		})
	}
}

func TestStreamKeepsActionsCompactedWhileItRuns(t *testing.T) {
	db, writer, cleanup := setupTestDB(t)
	defer cleanup()
	for _, seq := range []uint64{10, 20, 30} {
		writer.AddBulk(1000, 2000, 3000, seq)
	}
	if err := writer.FlushAllPartials(); err != nil {
		t.Fatal(err)
	}
	walIndex := NewWALIndex()
	for _, seq := range []uint64{40, 50} {
		walIndex.Add(WALEntry{GlobalSeq: seq, Account: 1000, Contract: 2000, Action: 3000})
	}
	compactor := NewWALCompactor(db, walIndex, writer)
	reader := NewChunkReader(db, NewWALReader(walIndex))

	var got []uint64
	err := reader.StreamWithSeqRange(1000, 10, 50, func(seq uint64) error {
		if len(got) == 0 {
			if err := compactor.Compact(); err != nil {
				return err
			}
		}
		got = append(got, seq)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if want := []uint64{10, 20, 30, 40, 50}; !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestLookupsDuringCompactionLoseNothing(t *testing.T) {
	db, writer, cleanup := setupTestDB(t)
	defer cleanup()
	walIndex := NewWALIndex()
	compactor := NewWALCompactor(db, walIndex, writer)
	reader := NewChunkReader(db, NewWALReader(walIndex))

	const lookupLimit = 5
	lookups := map[string]func() ([]uint64, error){
		"account last":           func() ([]uint64, error) { return reader.GetLastN(1000, lookupLimit) },
		"contract action last":   func() ([]uint64, error) { return reader.GetContractActionLastN(1000, 2000, 3000, lookupLimit) },
		"contract wildcard last": func() ([]uint64, error) { return reader.GetContractWildcardLastN(1000, 2000, lookupLimit) },
	}
	for name, lookup := range descendingRangeLookups {
		lookups[name] = func() ([]uint64, error) { return lookup(reader, 1, math.MaxUint64) }
	}

	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				compactor.Compact()
			}
		}
	}()
	defer func() { close(stop); <-done }()

	seq := uint64(0)
	for name, lookup := range lookups {
		for deadline := time.Now().Add(300 * time.Millisecond); time.Now().Before(deadline); {
			seq++
			walIndex.Add(WALEntry{GlobalSeq: seq, Account: 1000, Contract: 2000, Action: 3000})
			got, err := lookup()
			if err != nil {
				t.Fatal(err)
			}
			if len(got) == 0 || slices.Max(got) != seq {
				t.Errorf("%s: newest action %d is missing", name, seq)
				break
			}
		}
	}
}
