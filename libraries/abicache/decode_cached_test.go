package abicache

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/greymass/roborovski/libraries/chain"
)

func abiWithField(field string, padding int) string {
	var structs strings.Builder
	for i := 0; structs.Len() < padding; i++ {
		fmt.Fprintf(&structs, `,{"name":"unused%d","base":"","fields":[{"name":"owner","type":"name"},{"name":"amount","type":"asset"}]}`, i)
	}
	return `{"version":"eosio::abi/1.1","structs":[{"name":"act","base":"","fields":[{"name":"` + field + `","type":"uint64"}]}` +
		structs.String() + `],"actions":[{"name":"act","type":"act","ricardian_contract":""}]}`
}

func expectField(t *testing.T, r *Reader, atBlock uint32, field string) {
	t.Helper()
	got, err := r.Decode(7, chain.StringToName("act"), make([]byte, 8), atBlock)
	if err != nil {
		t.Fatalf("block %d: %v", atBlock, err)
	}
	if _, ok := got[field]; !ok || len(got) != 1 {
		t.Fatalf("block %d: got %v, want only field %q", atBlock, got, field)
	}
}

func openABIs(t *testing.T, dir string) *Reader {
	t.Helper()
	r, err := NewReader(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func TestDecodeReadsAnABIOnce(t *testing.T) {
	dir := t.TempDir()
	writeABIs(t, dir, abiWithField("one", 0), abiWithField("two", 0))
	r := openABIs(t, dir)
	expectField(t, r, 10, "one")

	if err := os.Truncate(filepath.Join(dir, "abis.dat"), 0); err != nil {
		t.Fatal(err)
	}
	expectField(t, r, 19, "one")
	if _, err := r.Decode(7, chain.StringToName("act"), make([]byte, 8), 20); err == nil {
		t.Fatal("decoded with an ABI that was never read")
	}
	if _, err := r.Get(7, 10); err == nil {
		t.Fatal("Get answered without the text")
	}
}

func TestGetReturnsTextAfterDecode(t *testing.T) {
	dir := t.TempDir()
	writeABIs(t, dir, abiWithField("one", 0))
	r := openABIs(t, dir)
	expectField(t, r, 10, "one")
	got, err := r.Get(7, 10)
	if err != nil || string(got) != abiWithField("one", 0) {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestDecodeRefusesClearedABI(t *testing.T) {
	dir := t.TempDir()
	writeABIs(t, dir, abiWithField("one", 0), "", abiWithField("three", 0))
	r := openABIs(t, dir)
	for range 2 {
		expectField(t, r, 10, "one")
		expectField(t, r, 30, "three")
		_, err := r.Decode(7, chain.StringToName("act"), make([]byte, 8), 20)
		if err == nil || !strings.Contains(err.Error(), "ABI was cleared") {
			t.Fatalf("cleared ABI: got %v", err)
		}
	}
}

func TestDecodeDropsParsedABIsWithTheIndex(t *testing.T) {
	first, second := abiWithField("old", 0), abiWithField("new", 0)
	for _, tc := range []struct {
		name  string
		reset func(t *testing.T, dir string)
	}{
		{"replaced", func(t *testing.T, dir string) {
			for _, name := range []string{"abis.dat", "abis.index"} {
				if err := os.Remove(filepath.Join(dir, name)); err != nil {
					t.Fatal(err)
				}
			}
			writeABIs(t, dir, second, second)
		}},
		{"shortened", func(t *testing.T, dir string) {
			if err := os.Truncate(filepath.Join(dir, "abis.index"), 0); err != nil {
				t.Fatal(err)
			}
			if err := os.Truncate(filepath.Join(dir, "abis.dat"), 0); err != nil {
				t.Fatal(err)
			}
			writeABIs(t, dir, second)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeABIs(t, dir, first, first)
			r := openABIs(t, dir)
			expectField(t, r, 10, "old")
			tc.reset(t, dir)
			expectField(t, r, 10, "new")
		})
	}
}

func TestDecodeDuringAReplacementLeavesNoOldABI(t *testing.T) {
	dir := t.TempDir()
	writeABIs(t, dir, abiWithField("old", 0))
	r := openABIs(t, dir)
	expectField(t, r, 10, "old")
	offset, parsed, err := r.findOffset(7, 10)
	if err != nil {
		t.Fatal(err)
	}
	old := parsed[offset]

	for _, name := range []string{"abis.dat", "abis.index"} {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	writeABIs(t, dir, abiWithField("new", 0))
	if _, err := r.Get(7, 10); err != nil {
		t.Fatal(err)
	}
	parsed[offset] = old
	expectField(t, r, 10, "new")
}

func TestDecodeRefusesClosedReader(t *testing.T) {
	dir := t.TempDir()
	writeABIs(t, dir, abiWithField("one", 0))
	r := openABIs(t, dir)
	expectField(t, r, 10, "one")
	r.Close()
	if _, err := r.Decode(7, chain.StringToName("act"), make([]byte, 8), 10); err == nil {
		t.Fatal("decoded after Close")
	}
}

func TestDecodeFromManyGoroutines(t *testing.T) {
	dir := t.TempDir()
	writeABIs(t, dir, abiWithField("one", 0), abiWithField("two", 0))
	r := openABIs(t, dir)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := range 200 {
				block, field := uint32(10), "one"
				if i%2 == 1 {
					block, field = 20, "two"
				}
				got, err := r.Decode(7, chain.StringToName("act"), make([]byte, 8), block)
				if _, ok := got[field]; err != nil || !ok {
					t.Errorf("block %d: got %v, %v", block, got, err)
					return
				}
			}
		})
	}
	wg.Wait()
}

func BenchmarkDecodeCachedABI(b *testing.B) {
	for _, padding := range []int{0, 120_000} {
		abi := abiWithField("value", padding)
		b.Run(fmt.Sprintf("abi=%dB", len(abi)), func(b *testing.B) {
			dir := b.TempDir()
			w, err := NewWriter(dir)
			if err != nil {
				b.Fatal(err)
			}
			if err := w.Write(1, 7, []byte(abi)); err != nil {
				b.Fatal(err)
			}
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
			r, err := NewReader(dir)
			if err != nil {
				b.Fatal(err)
			}
			defer r.Close()
			data := binary.LittleEndian.AppendUint64(nil, 42)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := r.Decode(7, chain.StringToName("act"), data, 1); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
