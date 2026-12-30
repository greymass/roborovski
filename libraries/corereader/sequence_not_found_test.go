package corereader

import (
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// storeWithBoundaryGap copies the fixture and starts block 17 one sequence later, so 95 lies between blocks 16 and 17.
func storeWithBoundaryGap(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.CopyFS(dir, os.DirFS(getTestDataPath())); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "history_0000000001-0000010000", "blocks.index")
	index, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const entry = 4 + 32*(17-2)
	if n, lo := binary.LittleEndian.Uint32(index[entry:]), binary.LittleEndian.Uint64(index[entry+16:]); n != 17 || lo != 95 {
		t.Fatalf("fixture entry is block %d from %d, want block 17 from 95", n, lo)
	}
	binary.LittleEndian.PutUint64(index[entry+16:], 96)
	if err := os.WriteFile(path, index, 0644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestLocalLookupTypesMissingSequence(t *testing.T) {
	dir := storeWithBoundaryGap(t)
	for name, open := range map[string]func() (*SliceReader, error){
		"query": func() (*SliceReader, error) { return NewSliceReader(dir) },
		"sync":  func() (*SliceReader, error) { return NewSliceReaderWithOptions(dir, SyncReaderOptions()) },
	} {
		sr, err := open()
		if err != nil {
			t.Fatal(err)
		}
		for _, seq := range []uint64{0, 95, 30958, 1 << 62} {
			if _, _, err := sr.GetActionsByGlobalSeqs([]uint64{seq}); !errors.Is(err, ErrSequenceNotFound) {
				t.Errorf("%s: sequence %d err = %v, want ErrSequenceNotFound", name, seq, err)
			}
		}
		if got, _, err := sr.GetActionsByGlobalSeqs([]uint64{96}); err != nil || got[0].BlockNum != 17 {
			t.Errorf("%s: sequence 96 = %+v, %v; want block 17", name, got, err)
		}
		sr.Close()
	}
}

func TestMissingSequenceReleasesSliceReaders(t *testing.T) {
	sr, err := NewSliceReader(storeWithBoundaryGap(t))
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	for i := 0; i < 5; i++ {
		if _, _, err := sr.GetActionsByGlobalSeqs([]uint64{95}); !errors.Is(err, ErrSequenceNotFound) {
			t.Fatal(err)
		}
	}
	reader, err := sr.getSliceReader(0)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.releaseSliceReader(reader)
	if refs := reader.refCount.Load(); refs != 1 {
		t.Fatalf("slice reader has %d references after 5 missing lookups, want only this test's", refs)
	}
}

func TestUnreadableStoreIsNotMissingSequence(t *testing.T) {
	dir := storeWithBoundaryGap(t)
	sr, err := NewSliceReader(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()
	if err := os.RemoveAll(filepath.Join(dir, "history_0000000001-0000010000")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := sr.GetActionsByGlobalSeqs([]uint64{100}); err == nil || errors.Is(err, ErrSequenceNotFound) {
		t.Errorf("stored sequence in an unreadable slice: err = %v, want a read failure", err)
	}
}

func TestHTTPLookupTypesOnlyCoreindexAnswer(t *testing.T) {
	for _, tc := range []struct {
		status  int
		body    string
		missing bool
	}{
		{http.StatusNotFound, "glob 5 not found: entry not found", true},
		{http.StatusNotFound, "Not found", false},
		{http.StatusInternalServerError, "failed to look up glob 5: input/output error", false},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, tc.body, tc.status)
		}))
		hr, err := NewHTTPReader(server.URL, false)
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = hr.GetActionsByGlobalSeqs([]uint64{5})
		if err == nil || errors.Is(err, ErrSequenceNotFound) != tc.missing {
			t.Errorf("%d %q: err = %v, want missing=%v", tc.status, tc.body, err, tc.missing)
		}
		hr.Close()
		server.Close()
	}
}
