package corereader

import (
	"errors"
	"os"
	"reflect"
	"testing"
)

func zeroFirstPage(t *testing.T, reads int) *int {
	t.Helper()
	orig := readDataLog
	calls := 0
	readDataLog = func(f *os.File, buf []byte) error {
		err := orig(f, buf)
		if calls++; calls <= reads {
			clear(buf[:min(4096, len(buf))])
		}
		return err
	}
	t.Cleanup(func() { readDataLog = orig })
	return &calls
}

func openChecksumFixture(t *testing.T) (*SliceReader, SliceInfo) {
	t.Helper()
	dir := getTestDataPath()
	if _, err := os.Stat(dir); os.IsNotExist(err) {
		t.Skip("Test data not available")
	}
	sr, err := NewSliceReaderWithOptions(dir, SyncReaderOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sr.Close() })
	for _, s := range sr.sharedMetadata.getSlices() {
		if s.Finalized {
			return sr, s
		}
	}
	t.Skip("no finalized slice")
	return nil, SliceInfo{}
}

func TestZeroedPageIsReadAgain(t *testing.T) {
	sr, slice := openChecksumFixture(t)
	first := max(slice.StartBlock, 2)
	last := first + 49
	read := map[string]func() (any, error){
		"GetRawBlockBatch":  func() (any, error) { return sr.GetRawBlockBatch(first, last) },
		"GetRawBlocksBatch": func() (any, error) { return sr.GetRawBlocksBatch(first, last) },
		"GetSliceBatch": func() (any, error) {
			batch, err := sr.GetSliceBatch(first, last)
			if err != nil {
				return nil, err
			}
			defer batch.Close()
			var blocks [][]byte
			for bn := first; bn <= last; bn++ {
				data, err := batch.ExtractBlock(bn)
				if err != nil {
					return nil, err
				}
				blocks = append(blocks, data)
			}
			return blocks, nil
		},
	}
	for name, fn := range read {
		t.Run(name, func(t *testing.T) {
			want, err := fn()
			if err != nil {
				t.Fatal(err)
			}
			calls := zeroFirstPage(t, 1)
			got, err := fn()
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatal("a zeroed page changed the blocks the reader returned")
			}
			if *calls != 2 {
				t.Fatalf("data.log read %d times, want 2", *calls)
			}
		})
	}
}

func TestPersistentChecksumFailureIsAnError(t *testing.T) {
	sr, slice := openChecksumFixture(t)
	first := max(slice.StartBlock, 2)
	zeroFirstPage(t, 1000)
	if _, err := sr.GetRawBlockBatch(first, first); !errors.Is(err, errSliceChecksum) {
		t.Errorf("GetRawBlockBatch error = %v, want errSliceChecksum", err)
	}
	if _, err := sr.GetRawBlocksBatch(first, first); !errors.Is(err, errSliceChecksum) {
		t.Errorf("GetRawBlocksBatch error = %v, want errSliceChecksum", err)
	}
	if _, err := sr.GetSliceBatch(first, first); !errors.Is(err, errSliceChecksum) {
		t.Errorf("GetSliceBatch error = %v, want errSliceChecksum", err)
	}
}
