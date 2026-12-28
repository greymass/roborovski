package internal

import (
	"encoding/binary"
	"math/rand/v2"
	"testing"
)

func BenchmarkBulkFlush(b *testing.B) {
	idx, err := NewTrxIndex(b.TempDir(), nil)
	if err != nil {
		b.Fatal(err)
	}
	defer idx.Close()
	bulk := NewBulkIndexer(idx, emptyBlockReader{}, &Config{BulkBufferMB: 3072})
	entries := make([]WALEntry, bulk.bufferLimit)
	b.SetBytes(int64(len(entries)) * WALEntrySize)
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		bulk.runCount = 0
		rng := rand.New(rand.NewPCG(459, 0))
		for i := range entries {
			var id [8]byte
			binary.LittleEndian.PutUint64(id[:], rng.Uint64())
			entries[i] = WALEntry{Prefix5: [5]byte(id[:5]), BlockNum: uint32(i/20 + 1)}
		}
		b.StartTimer()
		if err := bulk.doFlush(entries); err != nil {
			b.Fatal(err)
		}
	}
}
