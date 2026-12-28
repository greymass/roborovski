package internal

import (
	"encoding/binary"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"slices"
	"testing"
	"time"
)

func writeBulkRuns(t *testing.T, workers int, runs [][]WALEntry) (*TrxIndex, *BulkIndexer) {
	t.Helper()
	idx, err := NewTrxIndex(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { idx.Close() })
	bulk := NewBulkIndexer(idx, emptyBlockReader{}, &Config{Workers: workers, BulkBufferMB: 1})
	for _, run := range runs {
		if err := bulk.doFlush(slices.Clone(run)); err != nil {
			t.Fatal(err)
		}
	}
	bulk.lastBlock = 1000
	return idx, bulk
}

func expectedPartitions(runs [][]WALEntry) map[uint16][]byte {
	grouped := make(map[uint16][]WALEntry)
	for _, run := range runs {
		for _, e := range run {
			id := binary.BigEndian.Uint16(e.Prefix5[:2])
			grouped[id] = append(grouped[id], e)
		}
	}
	files := make(map[uint16][]byte)
	for id, entries := range grouped {
		slices.SortFunc(entries, func(a, b WALEntry) int {
			if c := slices.Compare(a.Prefix5[:], b.Prefix5[:]); c != 0 {
				return c
			}
			return int(a.BlockNum) - int(b.BlockNum)
		})
		minBlock, maxBlock := entries[0].BlockNum, entries[0].BlockNum
		var body []byte
		for _, e := range entries {
			minBlock, maxBlock = min(minBlock, e.BlockNum), max(maxBlock, e.BlockNum)
			body = append(body, e.Prefix5[2:]...)
			body = binary.LittleEndian.AppendUint32(body, e.BlockNum)
		}
		header := make([]byte, 32)
		copy(header, "TXIX")
		header[4] = 1
		binary.LittleEndian.PutUint64(header[5:], uint64(len(entries)))
		binary.LittleEndian.PutUint32(header[13:], minBlock)
		binary.LittleEndian.PutUint32(header[17:], maxBlock)
		files[id] = append(header, body...)
	}
	return files
}

func randomRuns(rng *rand.Rand, runCount, entries int, narrow func(*[5]byte)) [][]WALEntry {
	runs := make([][]WALEntry, runCount)
	for i := range runs {
		runs[i] = make([]WALEntry, entries)
		for j := range runs[i] {
			e := &runs[i][j]
			rng.Read(e.Prefix5[:])
			if narrow != nil {
				narrow(&e.Prefix5)
			}
			e.BlockNum = uint32(rng.Intn(1000) + 1)
		}
	}
	return runs
}

func TestBulkMergeWritesEveryPartition(t *testing.T) {
	rng := rand.New(rand.NewSource(446))
	edge := func(b0, b1 byte, block uint32) WALEntry {
		return WALEntry{Prefix5: [5]byte{b0, b1, 1, 2, 3}, BlockNum: block}
	}
	for _, tc := range []struct {
		name string
		runs [][]WALEntry
	}{
		{"spread", randomRuns(rng, 5, 400, nil)},
		{"large", randomRuns(rng, 2, 300_000, func(p *[5]byte) { p[0] &= 0x81 })},
		{"collisions", randomRuns(rng, 7, 20000, func(p *[5]byte) {
			p[0] = []byte{0x00, 0x42, 0xff}[p[0]%3]
			p[1] &= 0x83
			p[2], p[3] = 0, 0
			p[4] &= 0x0f
		})},
		{"edges", [][]WALEntry{
			{edge(0, 0, 9), edge(0xff, 0xff, 2)},
			{edge(0, 0, 3)},
			{edge(0x7f, 0xff, 5), edge(0x80, 0, 6), edge(0xff, 0xff, 1)},
		}},
	} {
		for _, workers := range []int{1, 16} {
			t.Run(fmt.Sprintf("%s/%d", tc.name, workers), func(t *testing.T) {
				idx, bulk := writeBulkRuns(t, workers, tc.runs)
				if err := bulk.Finalize(); err != nil {
					t.Fatal(err)
				}
				want := expectedPartitions(tc.runs)
				paths, err := filepath.Glob(filepath.Join(idx.basePath, "partitions", "*", "*"))
				if err != nil {
					t.Fatal(err)
				}
				if len(paths) != len(want) {
					t.Fatalf("wrote %d partitions, want %d", len(paths), len(want))
				}
				for id, content := range want {
					got, err := os.ReadFile(PartitionIDToPath(idx.basePath, id))
					if err != nil {
						t.Fatal(err)
					}
					if !slices.Equal(got, content) {
						t.Fatalf("partition %04x differs from its entries", id)
					}
				}
				left, _ := filepath.Glob(filepath.Join(bulk.tempDir, "*"))
				if meta := idx.GetMeta(); len(left) != 0 || meta.Mode != "live" || meta.BulkRunCount != 0 || meta.LastIndexedBlock != 1000 || meta.LastMergedBlock != 1000 {
					t.Fatalf("after merge: %d run files left, meta %+v", len(left), meta)
				}
			})
		}
	}
}

func TestBulkMergeRefusesDamagedRun(t *testing.T) {
	for _, tc := range []struct {
		name   string
		damage func([]byte) []byte
	}{
		{"cut entry", func(b []byte) []byte { return b[:len(b)-4] }},
		{"out of partition order", func(b []byte) []byte { return append(b, make([]byte, WALEntrySize)...) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runs := randomRuns(rand.New(rand.NewSource(1)), 2, 1000, nil)
			idx, bulk := writeBulkRuns(t, 4, runs)
			path := filepath.Join(bulk.tempDir, "run_000001.tmp")
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, tc.damage(data), 0644); err != nil {
				t.Fatal(err)
			}
			if err := bulk.Finalize(); err == nil {
				t.Fatal("merged a damaged run")
			}
			if meta := idx.GetMeta(); meta.Mode != "bulk" || meta.BulkRunCount != 2 {
				t.Fatalf("failed merge changed meta: %+v", meta)
			}
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("failed merge removed a run: %v", err)
			}
		})
	}
}

func TestBulkMergeMemoryIsBounded(t *testing.T) {
	const runCount, entries = 8, 1_000_000
	runs := randomRuns(rand.New(rand.NewSource(2)), runCount, entries, func(p *[5]byte) { p[0] &= 0xc0 })
	_, bulk := writeBulkRuns(t, 2, runs)
	runs = nil
	defer debug.SetGCPercent(debug.SetGCPercent(10))
	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	base := stats.HeapAlloc

	stop, peak := make(chan struct{}), make(chan uint64)
	go func() {
		var highest uint64
		for {
			select {
			case <-stop:
				peak <- highest
				return
			case <-time.After(5 * time.Millisecond):
				var stats runtime.MemStats
				runtime.ReadMemStats(&stats)
				highest = max(highest, stats.HeapAlloc)
			}
		}
	}()
	err := bulk.Finalize()
	close(stop)
	highest := <-peak
	if err != nil {
		t.Fatal(err)
	}
	grown := (max(highest, base) - base) >> 20
	t.Logf("merge of %d MiB of runs grew the heap by %d MiB", runCount*entries*WALEntrySize>>20, grown)
	if grown > 24 {
		t.Fatalf("merge of %d MiB of runs grew the heap by %d MiB", runCount*entries*WALEntrySize>>20, grown)
	}
}
