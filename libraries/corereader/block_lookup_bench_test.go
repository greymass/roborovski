package corereader

import (
	"os"
	"testing"
)

func BenchmarkUncachedSliceBlockRead(b *testing.B) {
	path := slicePathFor(getTestDataPath(), 1)
	if _, err := os.Stat(path); err != nil {
		b.Skip("Test data not available")
	}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r, err := newSliceReader(path, 1, nil)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := r.readBlockData(10001 + uint32(i%10000)); err != nil {
			b.Fatal(err)
		}
		r.close()
	}
}
