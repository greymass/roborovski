package abicache

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func BenchmarkGetRarelyChangedContract(b *testing.B) {
	const entries, contracts = 70654, 9123
	dir := b.TempDir()
	index := make([]byte, entries*indexEntrySize)
	for i := 0; i < entries; i++ {
		e := index[i*indexEntrySize:]
		binary.LittleEndian.PutUint32(e, uint32(i+1))
		contract := uint64(i%contracts) + 1
		if i > entries-31050 && contract == 1 {
			contract = 2
		}
		binary.LittleEndian.PutUint64(e[4:], contract)
	}
	record := make([]byte, dataHeaderSize+2)
	binary.LittleEndian.PutUint32(record[12:], 2)
	copy(record[dataHeaderSize:], "{}")
	if err := os.WriteFile(filepath.Join(dir, "abis.index"), index, 0o644); err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "abis.dat"), record, 0o644); err != nil {
		b.Fatal(err)
	}
	r, err := NewReader(dir)
	if err != nil {
		b.Fatal(err)
	}
	defer r.Close()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.Get(1, entries); err != nil {
			b.Fatal(err)
		}
	}
}
