package internal

import (
	"bytes"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/greymass/roborovski/libraries/corereader"
)

func TestMergeMatchesLegacy(t *testing.T) {
	cases := []struct {
		name    string
		entries func(t *testing.T) []Entry
	}{
		{"skewed", func(*testing.T) []Entry { return syntheticEntries(500_000, true, 1) }},
		{"flat", func(*testing.T) []Entry { return syntheticEntries(300_000, false, 2) }},
		{"shuffled within account", func(*testing.T) []Entry { return shuffledEntries(syntheticEntries(40_000, true, 3), 4) }},
		{"chunk boundaries", func(*testing.T) []Entry { return boundaryEntries() }},
		{"corereader testdata slices", func(t *testing.T) []Entry {
			return storeEntries(t, filepath.Join("..", "..", "..", "libraries", "corereader", "testdata", "slices"))
		}},
	}
	if store := os.Getenv("ACTIONINDEX_MERGE_STORE"); store != "" {
		cases = append(cases, struct {
			name    string
			entries func(t *testing.T) []Entry
		}{"store " + store, func(t *testing.T) []Entry { return storeEntries(t, store) }})
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entries := tc.entries(t)
			if len(entries) == 0 {
				t.Fatal("no entries")
			}
			want, wantStats := legacyMergeChunks(entries)
			t.Logf("%d entries, %d chunks", len(entries), len(want))

			for _, workers := range []int{1, 3, runtime.GOMAXPROCS(0)} {
				got, gotStats := buildMergeChunks(entries, workers)
				gotStats.BytesWritten = 0
				for _, c := range got {
					gotStats.BytesWritten += int64(len(c.Encoded))
				}
				if gotStats != wantStats {
					t.Fatalf("workers %d: stats %+v, legacy %+v", workers, gotStats, wantStats)
				}
				compareChunkSets(t, chunkPairs(want), chunkPairs(got))
			}

			db, err := pebble.Open(filepath.Join(t.TempDir(), "db"), &pebble.Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			stats, err := (&Merger{db: db}).MergeEntries(entries)
			if err != nil {
				t.Fatal(err)
			}
			if stats != wantStats {
				t.Fatalf("MergeEntries stats %+v, legacy %+v", stats, wantStats)
			}
			compareChunkSets(t, dedupeLastWins(chunkPairs(want)), dbPairs(t, db))
		})
	}
}

func BenchmarkMergeChunks(b *testing.B) {
	n, _ := strconv.Atoi(os.Getenv("ACTIONINDEX_MERGE_BENCH_ENTRIES"))
	if n <= 0 {
		b.Skip("set ACTIONINDEX_MERGE_BENCH_ENTRIES (e.g. 150000000) to run")
	}
	paths := []struct {
		name  string
		merge func([]Entry) ([]ChunkToWrite, MergeStats)
	}{
		{"new", func(e []Entry) ([]ChunkToWrite, MergeStats) { return buildMergeChunks(e, runtime.GOMAXPROCS(0)) }},
		{"legacy", legacyMergeChunks},
	}
	for _, set := range []struct {
		name   string
		skewed bool
	}{{"skewed", true}, {"flat", false}} {
		b.Run(set.name, func(b *testing.B) {
			entries := syntheticEntries(n, set.skewed, 1)
			for _, p := range paths {
				b.Run(p.name, func(b *testing.B) {
					runtime.GC()
					b.ReportAllocs()
					cpu0 := processCPU()
					iters := 0
					for b.Loop() {
						p.merge(entries)
						iters++
					}
					b.ReportMetric((processCPU()-cpu0).Seconds()/float64(iters), "cpu-s/op")
				})
			}
		})
	}
}

type chunkPair struct {
	key, value []byte
}

func chunkPairs(chunks []ChunkToWrite) []chunkPair {
	pairs := make([]chunkPair, len(chunks))
	for i := range chunks {
		pairs[i] = chunkPair{chunks[i].MakeKey(), chunks[i].Encoded}
	}
	slices.SortStableFunc(pairs, func(a, b chunkPair) int { return bytes.Compare(a.key, b.key) })
	return pairs
}

func dedupeLastWins(pairs []chunkPair) []chunkPair {
	out := pairs[:0:0]
	for _, p := range pairs {
		if len(out) > 0 && bytes.Equal(out[len(out)-1].key, p.key) {
			out[len(out)-1] = p
			continue
		}
		out = append(out, p)
	}
	return out
}

func dbPairs(t *testing.T, db *pebble.DB) []chunkPair {
	iter, err := db.NewIter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()
	var pairs []chunkPair
	for iter.First(); iter.Valid(); iter.Next() {
		pairs = append(pairs, chunkPair{slices.Clone(iter.Key()), slices.Clone(iter.Value())})
	}
	return pairs
}

func compareChunkSets(t *testing.T, want, got []chunkPair) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d chunks, legacy %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i].key, want[i].key) {
			t.Fatalf("chunk %d key %x, legacy %x", i, got[i].key, want[i].key)
		}
		if !bytes.Equal(got[i].value, want[i].value) {
			t.Fatalf("chunk %d (key %x) differs from legacy", i, got[i].key)
		}
	}
}

func nameLike(r *rand.Rand) uint64 {
	var v uint64
	for i := range 1 + r.IntN(12) {
		v |= uint64(1+r.IntN(31)) << (59 - 5*i)
	}
	return v
}

func syntheticEntries(n int, skewed bool, seed uint64) []Entry {
	r := rand.New(rand.NewPCG(seed, 7))
	tail := make([]uint64, 60_000)
	for i := range tail {
		tail[i] = nameLike(r)
	}
	zipf := rand.NewZipf(r, 1.15, 4, uint64(len(tail)-1))
	hot := []uint64{nameLike(r), nameLike(r)}
	others := make([]uint64, 8)
	for i := range others {
		others[i] = nameLike(r)
	}
	contracts := make([]uint64, 200)
	for i := range contracts {
		contracts[i] = nameLike(r)
	}
	token, eidos, transfer := hot[0], hot[1], nameLike(r)

	entries := make([]Entry, n)
	for i := range entries {
		var account uint64
		p := r.Float64()
		switch {
		case skewed && p < 0.22:
			account = hot[0]
		case skewed && p < 0.44:
			account = hot[1]
		case skewed && p < 0.52:
			account = others[r.IntN(len(others))]
		default:
			account = tail[zipf.Uint64()]
		}
		var contract, action uint64
		switch q := r.Float64(); {
		case q < 0.55:
			contract, action = token, transfer
		case q < 0.85:
			contract, action = eidos, transfer
		default:
			contract, action = contracts[r.IntN(len(contracts))], uint64(1+r.IntN(5))
		}
		entries[i] = Entry{Account: account, Contract: contract, Action: action, GlobalSeq: 1_000_000_000 + uint64(i)*2/5}
	}
	return entries
}

func shuffledEntries(entries []Entry, seed uint64) []Entry {
	r := rand.New(rand.NewPCG(seed, 11))
	r.Shuffle(len(entries), func(i, j int) { entries[i], entries[j] = entries[j], entries[i] })
	return entries
}

func boundaryEntries() []Entry {
	const account, contract, transfer, issue = 0x5530EA033482A600, 0x5530EA033482A600, 0xCDCD3C2D57000000, 0x7519DE0000000000
	var entries []Entry
	seq := uint64(500)
	add := func(acc, con, act uint64, n int) {
		for range n {
			entries = append(entries, Entry{Account: acc, Contract: con, Action: act, GlobalSeq: seq})
			seq++
		}
	}
	add(account, contract, transfer, 2*ChunkSize+1)
	add(account, contract, issue, ChunkSize)
	add(account, 0, 0, ChunkSize-1)
	add(0, 0, 0, 3)
	add(1, contract, transfer, 1)
	add(account, contract, transfer, ChunkSize)
	return entries
}

func storeEntries(t *testing.T, path string) []Entry {
	t.Helper()
	sr, err := corereader.NewSliceReader(path)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	var entries []Entry
	for _, info := range sr.GetSliceInfos() {
		// Block 1 is genesis and has no trace in the store.
		start := max(info.StartBlock, 2)
		batch, err := sr.GetSliceBatch(start, info.EndBlock)
		if err != nil {
			t.Fatal(err)
		}
		blocks, err := corereader.FilterBlocksParallel(batch, start, info.EndBlock, nil, 0)
		batch.Close()
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range blocks {
			for _, a := range b.Actions {
				entries = append(entries, Entry{Account: a.Account, Contract: a.Contract, Action: a.Action, GlobalSeq: a.GlobalSeq})
			}
		}
	}
	return entries
}

func processCPU() time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}
