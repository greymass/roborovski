package corereader

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/compression"
)

func TestTransactionIDsIncludeOnblock(t *testing.T) {
	reader, err := NewSliceReader("testdata/slices")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()

	actions, _, err := reader.GetActionsByGlobalSeqs([]uint64{1260})
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) != 1 || actions[0].Act.Account != "eosio" || actions[0].Act.Name != "onblock" {
		t.Fatalf("expected onblock fixture, got %v", actions)
	}
	ids, _, _, err := reader.GetTransactionIDsOnly(500)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(ids, actions[0].TrxID) {
		t.Fatalf("onblock transaction %s missing from %v", actions[0].TrxID, ids)
	}
}

func batchOf(first, last uint32, blocks map[uint32][]byte) *SliceBatch {
	sb := &SliceBatch{sliceStart: first, sliceEnd: last, mmapData: []byte{}, index: map[uint32]blockIndexEntry{}}
	for num, data := range blocks {
		sb.index[num] = blockIndexEntry{Offset: uint64(len(sb.mmapData)), Size: uint32(len(data))}
		sb.mmapData = append(sb.mmapData, 0, 0, 0, 0)
		sb.mmapData = append(sb.mmapData, data...)
	}
	return sb
}

func TestExtractTransactionIDsOnlyNamesUnreadableBlock(t *testing.T) {
	ids := make([][32]byte, 3)
	whole := createBlockDataWithTxIDs(6, 4, ids)
	compressed, err := compression.ZstdCompressLevel(nil, createBlockDataWithTxIDs(6, 4, make([][32]byte, 9000)), 3)
	if err != nil {
		t.Fatal(err)
	}
	hugeCount := append(slices.Clone(whole[:49]), 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01)

	tests := map[string]struct {
		data   []byte
		change func(*SliceBatch)
	}{
		"list cut short":                  {data: whole[:len(whole)-1]},
		"count past the data":             {data: hugeCount},
		"no transaction count":            {data: whole[:49]},
		"short header":                    {data: whole[:47]},
		"empty":                           {data: []byte{}},
		"does not decompress":             {data: compressed[:len(compressed)-5]},
		"compressed, list cut short":      {data: compress(t, whole[:len(whole)-1])},
		"compressed, count past the data": {data: compress(t, hugeCount)},
		"no index entry":                  {data: whole, change: func(sb *SliceBatch) { delete(sb.index, 6) }},
		"entry past the data": {data: whole, change: func(sb *SliceBatch) {
			sb.index[6] = blockIndexEntry{Offset: uint64(len(sb.mmapData)) - 10, Size: 100}
		}},
		"entry offset overflows": {data: whole, change: func(sb *SliceBatch) {
			sb.index[6] = blockIndexEntry{Offset: ^uint64(0) - 10, Size: 100}
		}},
		"open slice, list cut short": {change: func(sb *SliceBatch) {
			sb.preExtractedBlocks = map[uint32][]byte{5: whole, 6: whole[:len(whole)-1], 7: whole}
		}},
		"open slice, no block": {change: func(sb *SliceBatch) {
			sb.preExtractedBlocks = map[uint32][]byte{5: whole, 7: whole}
		}},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			sb := batchOf(5, 7, map[uint32][]byte{5: whole, 6: tc.data, 7: whole})
			if tc.change != nil {
				tc.change(sb)
			}
			got, err := sb.ExtractTransactionIDsOnly(2)
			if err == nil || !strings.Contains(err.Error(), "block 6") {
				t.Fatalf("error = %v, want one that names block 6", err)
			}
			if got != nil {
				t.Fatalf("returned IDs of %d blocks with the error", len(got))
			}
		})
	}
}

func TestExtractTransactionIDsOnlyReadsEveryBlock(t *testing.T) {
	for _, count := range []int{0, 1, 10000, 10001, 20000} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			ids := make([][32]byte, count)
			for i := range ids {
				ids[i] = [32]byte{byte(i), byte(i >> 8), byte(i >> 16), 1}
			}
			data := createBlockDataWithTxIDs(2, 4, ids)
			compressed, err := compression.ZstdCompressLevel(nil, data, 3)
			if err != nil {
				t.Fatal(err)
			}
			got, err := batchOf(2, 3, map[uint32][]byte{2: data, 3: compressed}).ExtractTransactionIDsOnly(2)
			if err != nil {
				t.Fatal(err)
			}
			for num := uint32(2); num <= 3; num++ {
				if found, ok := got[num]; !ok || !slices.Equal(found, ids) {
					t.Fatalf("block %d: %d IDs, want %d", num, len(found), count)
				}
			}
		})
	}
}

func TestExtractTransactionIDsOnlySkipsOnlyBlockOne(t *testing.T) {
	reader, err := NewSliceReader("testdata/slices")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	for start := uint32(1); start < 30000; start += 10000 {
		batch, err := reader.GetSliceBatch(start, start+9999)
		if err != nil {
			t.Fatal(err)
		}
		got, err := batch.ExtractTransactionIDsOnly(4)
		batch.Close()
		if err != nil {
			t.Fatal(err)
		}
		want := 10000
		if start == 1 {
			want = 9999
		}
		if len(got) != want {
			t.Fatalf("slice at %d: %d blocks, want %d", start, len(got), want)
		}
	}
}

func compress(t *testing.T, data []byte) []byte {
	t.Helper()
	compressed, err := compression.ZstdCompressLevel(nil, data, 3)
	if err != nil {
		t.Fatal(err)
	}
	return compressed
}

func TestExtractTransactionIDsOnlyMatchesFullDecode(t *testing.T) {
	rng := rand.New(rand.NewPCG(463, 1))
	tests := []struct {
		ids, tail int
		random    bool
	}{
		{ids: 0, tail: 0},
		{ids: 3, tail: 1_000},
		{ids: 3, tail: 100_000, random: true},
		{ids: 40, tail: 600_000},
		{ids: 40, tail: 600_000, random: true},
		{ids: 5_000, tail: 300_000, random: true},
		{ids: 783, tail: 2_400_000, random: true},
	}
	blocks := map[uint32][]byte{}
	want := map[uint32][][32]byte{}
	for i, tc := range tests {
		ids := make([][32]byte, tc.ids)
		for j := range ids {
			for k := range ids[j] {
				ids[j][k] = byte(rng.Uint32())
			}
		}
		tail := make([]byte, tc.tail)
		for j := range tail {
			if tc.random {
				tail[j] = byte(rng.Uint32())
			} else {
				tail[j] = byte(j % 251)
			}
		}
		data := append(createBlockDataWithTxIDs(uint32(10+i), 4, ids), tail...)
		full, err := extractTransactionIDsFromBytes(data)
		if err != nil || !slices.Equal(full, ids) {
			t.Fatalf("case %d: full decode gave %d IDs (%v), want %d", i, len(full), err, len(ids))
		}
		blocks[uint32(10+i)] = compress(t, data)
		want[uint32(10+i)] = full
	}
	for _, workers := range []int{1, 8} {
		got, err := batchOf(10, uint32(9+len(tests)), blocks).ExtractTransactionIDsOnly(workers)
		if err != nil {
			t.Fatal(err)
		}
		for num, ids := range want {
			if !slices.Equal(got[num], ids) {
				t.Fatalf("%d workers, block %d: %d IDs differ from the full decode's %d", workers, num, len(got[num]), len(ids))
			}
		}
	}
}
