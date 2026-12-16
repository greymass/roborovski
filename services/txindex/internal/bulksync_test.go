package internal

import (
	"context"
	"errors"
	"testing"
	"unsafe"

	"github.com/greymass/roborovski/libraries/corereader"
)

type emptyBlockReader struct {
	corereader.Reader
}

func (emptyBlockReader) GetTransactionIDsOnly(uint32) ([]string, string, string, error) {
	return nil, "", "", nil
}

func TestBulkTimingReporter(t *testing.T) {
	for _, tc := range []struct {
		name   string
		timing bool
		debug  bool
	}{
		{"disabled", false, false},
		{"timing", true, false},
		{"debug", false, true},
		{"both", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idx, err := NewTrxIndex(t.TempDir(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer idx.Close()
			bulk := NewBulkIndexer(idx, emptyBlockReader{}, &Config{Timing: tc.timing, Debug: tc.debug, Workers: 1, BulkBufferMB: 1})
			if err := bulk.ProcessRange(context.Background(), 1, 1); err != nil {
				t.Fatal(err)
			}
			stopped := false
			select {
			case <-bulk.timing.stopChan:
				stopped = true
			default:
			}
			if stopped != tc.timing {
				t.Fatalf("reporter ran and stopped = %v, want %v", stopped, tc.timing)
			}
		})
	}
}

func TestBulkBufferEntries_SplitsTotalMemoryAcrossBothBuffers(t *testing.T) {
	for _, tc := range []struct {
		mb   int
		want int
	}{
		{3072, 134217728},
		{1, 43690},
	} {
		if got := bulkBufferEntries(tc.mb); got != tc.want {
			t.Errorf("bulkBufferEntries(%d) = %d, want %d", tc.mb, got, tc.want)
		}
		if mem := 2 * bulkBufferEntries(tc.mb) * int(unsafe.Sizeof(WALEntry{})); mem > tc.mb*1024*1024 {
			t.Errorf("bulk-buffer-mb %d allocates %d bytes across both buffers", tc.mb, mem)
		}
	}
}

type failedBlockReader struct {
	emptyBlockReader
	err error
}

func (r failedBlockReader) GetTransactionIDsOnly(num uint32) ([]string, string, string, error) {
	if num == 2 {
		return nil, "", "", r.err
	}
	return nil, "", "", nil
}

func TestBulkReadFailureStopsAtGap(t *testing.T) {
	idx, err := NewTrxIndex(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	failure := errors.New("block unavailable")
	bulk := NewBulkIndexer(idx, failedBlockReader{err: failure}, &Config{Workers: 2, BulkBufferMB: 1})
	if err := bulk.ProcessRange(context.Background(), 2, 100000); !errors.Is(err, failure) {
		t.Fatalf("bulk error %v", err)
	}
	if got := idx.LastIndexedBlock(); got != 0 {
		t.Fatalf("advanced to %d across failed slice", got)
	}
}

func TestBulkCancelKeepsProgress(t *testing.T) {
	idx, err := NewTrxIndex(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.Close()
	idx.SetLastIndexedBlock(1234)
	bulk := NewBulkIndexer(idx, emptyBlockReader{}, &Config{Workers: 2, BulkBufferMB: 1})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := bulk.ProcessRange(ctx, 1235, 100000); err != nil {
		t.Fatal(err)
	}
	if got := idx.LastIndexedBlock(); got != 1234 {
		t.Fatalf("progress after interrupt: %d", got)
	}
}
