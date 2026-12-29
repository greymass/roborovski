package compression

import (
	"bytes"
	"io"
	"math/rand/v2"
	"sync"
	"testing"
)

func randomFrame(t *testing.T, seed uint64, size int) ([]byte, []byte) {
	t.Helper()
	rng := rand.New(rand.NewPCG(seed, 2))
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(rng.Uint32())
	}
	frame, err := ZstdCompressLevel(nil, data, 3)
	if err != nil {
		t.Fatal(err)
	}
	return data, frame
}

func TestZstdStreamReadsPrefixAndResets(t *testing.T) {
	s, err := NewZstdStream()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	for i, size := range []int{50, 100_000, 2_000_000, 300_000} {
		data, frame := randomFrame(t, uint64(i), size)
		if err := s.Reset(frame); err != nil {
			t.Fatal(err)
		}
		prefix := make([]byte, min(size, 1000))
		if _, err := io.ReadFull(s, prefix); err != nil {
			t.Fatalf("size %d: %v", size, err)
		}
		if !bytes.Equal(prefix, data[:len(prefix)]) {
			t.Fatalf("size %d: prefix differs", size)
		}
	}
	data, frame := randomFrame(t, 9, 700_000)
	if err := s.Reset(frame); err != nil {
		t.Fatal(err)
	}
	all, err := io.ReadAll(s)
	if err != nil || !bytes.Equal(all, data) {
		t.Fatalf("whole frame: %d bytes (%v), want %d", len(all), err, len(data))
	}
}

func TestZstdStreamLeavesPooledDecodersWorking(t *testing.T) {
	data, frame := randomFrame(t, 3, 1_000_000)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := NewZstdStream()
			if err != nil {
				t.Error(err)
				return
			}
			defer s.Close()
			buf := make([]byte, 64)
			for range 20 {
				if err := s.Reset(frame); err != nil {
					t.Error(err)
					return
				}
				if _, err := io.ReadFull(s, buf); err != nil {
					t.Error(err)
					return
				}
				out, err := ZstdDecompress(nil, frame)
				if err != nil || !bytes.Equal(out, data) {
					t.Errorf("pooled decode: %d bytes (%v)", len(out), err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestZstdDecompressIntoRefusesSmallBuffer(t *testing.T) {
	data, frame := randomFrame(t, 4, 400_000)
	if _, err := ZstdDecompressInto(make([]byte, 300*1024), frame); !ZstdIsDstSizeTooSmallError(err) {
		t.Fatalf("error = %v, want buffer too small", err)
	}
	dst := make([]byte, len(data))
	n, err := ZstdDecompressInto(dst, frame)
	if err != nil || !bytes.Equal(dst[:n], data) {
		t.Fatalf("exact buffer: %d bytes (%v)", n, err)
	}
}
