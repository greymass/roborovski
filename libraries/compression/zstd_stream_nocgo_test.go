//go:build !cgo

package compression

import (
	"io"
	"testing"
)

func TestZstdStreamStopsBeforeTheFrameEnds(t *testing.T) {
	s, err := NewZstdStream()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, frame := randomFrame(t, 5, 2_000_000)
	if err := s.Reset(frame); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(s, make([]byte, 100)); err != nil {
		t.Fatal(err)
	}
	if left := s.src.Len(); left < len(frame)/2 {
		t.Fatalf("read %d of %d compressed bytes for a 100-byte prefix", len(frame)-left, len(frame))
	}
	if _, err := io.ReadAll(s); err != nil {
		t.Fatal(err)
	}
	if left := s.src.Len(); left != 0 {
		t.Fatalf("whole read left %d compressed bytes", left)
	}
}

func BenchmarkZstdDecompressIntoSmallBuffer(b *testing.B) {
	_, frame := randomFrame(&testing.T{}, 6, 900_000)
	dst := make([]byte, 300*1024)
	b.ReportAllocs()
	for b.Loop() {
		ZstdDecompressInto(dst, frame)
	}
}
