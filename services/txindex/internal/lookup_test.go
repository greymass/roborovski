package internal

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type unreadableHistory struct {
	corereader.Reader
}

func (unreadableHistory) GetTransactionIDsOnly(uint32) ([]string, string, string, error) {
	return nil, "", "", errors.New("failed to mmap data log: cannot allocate memory")
}

func (unreadableHistory) GetStateProps(bool) (uint32, uint32, error) {
	return 100, 100, nil
}

func partitionTrxID(partition uint16, fill byte) string {
	return fmt.Sprintf("%04x", partition) + strings.Repeat(fmt.Sprintf("%02x", fill), 30)
}

func mergedIndex(t *testing.T, history corereader.Reader, blocks map[uint32][]string) *TrxIndex {
	t.Helper()
	idx, err := NewTrxIndex(t.TempDir(), history)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { idx.Close() })
	syncer := NewLiveSyncer(idx, nil, &Config{})
	for block, ids := range blocks {
		if _, err := syncer.processBlock(&BlockData{BlockNum: block, TrxIDs: ids}); err != nil {
			t.Fatal(err)
		}
	}
	if err := syncer.TriggerMerge(); err != nil {
		t.Fatal(err)
	}
	return idx
}

func TestLookupReportsUnreadableBlock(t *testing.T) {
	id := partitionTrxID(7, 0xab)
	idx := mergedIndex(t, unreadableHistory{}, map[uint32][]string{2: {id}})
	before := testutil.ToFloat64(lookupFailures.WithLabelValues("block"))

	_, err := idx.Lookup(id)
	if err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("lookup error = %v, want a read failure", err)
	}
	if got := testutil.ToFloat64(lookupFailures.WithLabelValues("block")) - before; got != 1 {
		t.Fatalf("block failures counted %v, want 1", got)
	}

	rpc := NewRPCServer(idx, unreadableHistory{}, nil, &Config{})
	req := httptest.NewRequest(http.MethodPost, "/v1/history/get_transaction", bytes.NewBufferString(`{"id":"`+id+`"}`))
	rec := httptest.NewRecorder()
	rpc.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500: %s", rec.Code, rec.Body)
	}
}

func TestLookupMissStaysNotFound(t *testing.T) {
	id := partitionTrxID(7, 0xab)
	history := transactionHistory{blocks: map[uint32][]string{2: {id}}}
	idx := mergedIndex(t, history, map[uint32][]string{2: {id}})
	if _, err := idx.Lookup(partitionTrxID(8, 0xcd)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("lookup error = %v, want not found", err)
	}
}

func TestLookupReportsUnmappablePartition(t *testing.T) {
	id := partitionTrxID(9, 0xab)
	history := transactionHistory{blocks: map[uint32][]string{2: {id}}}
	idx := mergedIndex(t, history, map[uint32][]string{2: {id}})
	idx.Close()
	if err := os.WriteFile(PartitionIDToPath(idx.basePath, 9), []byte("short"), 0644); err != nil {
		t.Fatal(err)
	}
	before := testutil.ToFloat64(lookupFailures.WithLabelValues("partition"))

	_, err := idx.Lookup(id)
	if err == nil || errors.Is(err, ErrNotFound) {
		t.Fatalf("lookup error = %v, want a partition failure", err)
	}
	if got := testutil.ToFloat64(lookupFailures.WithLabelValues("partition")) - before; got != 1 {
		t.Fatalf("partition failures counted %v, want 1", got)
	}
}

func TestMappedPartitionCap(t *testing.T) {
	blocks := map[uint32][]string{}
	var ids []string
	for p := range uint16(6) {
		id := partitionTrxID(p, 0x11)
		ids = append(ids, id)
		blocks[uint32(p)+2] = []string{id}
	}
	idx := mergedIndex(t, transactionHistory{blocks: blocks}, blocks)
	idx.LimitMappedPartitions(2)
	base := MappedPartitions()

	for round := range 3 {
		for i, id := range ids {
			block, err := idx.Lookup(id)
			if err != nil || block != uint32(i)+2 {
				t.Fatalf("round %d lookup %d = %d, %v", round, i, block, err)
			}
			if mapped := MappedPartitions() - base; mapped > 2 {
				t.Fatalf("%d partitions mapped, cap is 2", mapped)
			}
		}
	}
}

func TestLookupsDuringMerge(t *testing.T) {
	blocks := map[uint32][]string{}
	var ids []string
	for p := range uint16(64) {
		id := partitionTrxID(p, 0x22)
		ids = append(ids, id)
		blocks[uint32(p)+2] = []string{id}
	}
	history := transactionHistory{blocks: blocks}

	for _, limit := range []int{0, 3} {
		t.Run(fmt.Sprintf("cap %d", limit), func(t *testing.T) {
			idx := mergedIndex(t, history, blocks)
			idx.LimitMappedPartitions(limit)
			syncer := NewLiveSyncer(idx, nil, &Config{})

			stop := make(chan struct{})
			errs := make(chan error, 8)
			var wg sync.WaitGroup
			for w := range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for n := w; ; n++ {
						select {
						case <-stop:
							return
						default:
						}
						i := n % len(ids)
						if block, err := idx.Lookup(ids[i]); err != nil || block != uint32(i)+2 {
							errs <- fmt.Errorf("lookup %d = %d, %v", i, block, err)
							return
						}
					}
				}()
			}
			for range 20 {
				for block, blockIDs := range blocks {
					if _, err := syncer.processBlock(&BlockData{BlockNum: block, TrxIDs: blockIDs}); err != nil {
						t.Fatal(err)
					}
				}
				if err := syncer.TriggerMerge(); err != nil {
					t.Fatal(err)
				}
			}
			close(stop)
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
		})
	}
}
