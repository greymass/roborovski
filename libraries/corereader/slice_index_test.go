package corereader

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func indexEntries(blocks ...uint32) []byte {
	data := make([]byte, sliceIndexHeaderSize)
	for i, bn := range blocks {
		var e [sliceIndexEntrySize]byte
		e[0], e[1], e[2], e[3] = byte(bn), byte(bn>>8), byte(bn>>16), byte(bn>>24)
		e[4], e[12], e[16], e[24] = byte(i+1), byte(i+2), byte(i+3), byte(i+4)
		data = append(data, e[:]...)
	}
	return data
}

func TestSliceIndexLookupMatchesFullIndex(t *testing.T) {
	real := readTestIndex(t, 1)
	cases := map[string][]byte{
		"real slice":           real,
		"part of a slice":      real[:4+4321*sliceIndexEntrySize],
		"torn last entry":      real[:4+100*sliceIndexEntrySize+17],
		"no entries":           indexEntries(),
		"one block":            indexEntries(10001),
		"gap":                  indexEntries(10001, 10002, 10004, 10005),
		"repeated block":       indexEntries(10001, 10002, 10002, 10003),
		"out of order":         indexEntries(10002, 10001, 10003),
		"starts mid-slice":     indexEntries(10500, 10501, 10502),
		"last before the rest": indexEntries(10003, 10001),
	}
	limits := map[string]func() (uint32, bool){
		"no limit":        nil,
		"limit not set":   func() (uint32, bool) { return 0, false },
		"limit zero":      func() (uint32, bool) { return 0, true },
		"limit at 10002":  func() (uint32, bool) { return 10002, true },
		"limit mid-slice": func() (uint32, bool) { return 15000, true },
		"limit above":     func() (uint32, bool) { return 90000, true },
	}
	for name, data := range cases {
		for limitName, limit := range limits {
			t.Run(name+"/"+limitName, func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "blocks.index")
				if err := os.WriteFile(path, data, 0o644); err != nil {
					t.Fatal(err)
				}
				want, err := loadBlockIndexSimple(path)
				if err != nil {
					t.Fatal(err)
				}
				want = boundIndex(want, limit)
				idx, err := openSliceIndex(path, limit)
				if err != nil {
					t.Fatal(err)
				}
				defer idx.close()
				if idx.isEmpty() != (len(want) == 0) {
					t.Fatalf("isEmpty = %v with %d entries", idx.isEmpty(), len(want))
				}
				for bn := uint32(9990); bn <= 20010; bn++ {
					got, found := idx.lookup(bn)
					exp, ok := want[bn]
					if found != ok || got != exp {
						t.Fatalf("block %d: got %+v, %v; want %+v, %v", bn, got, found, exp, ok)
					}
				}
				all, err := idx.all()
				if err != nil || len(all) != len(want) {
					t.Fatalf("all: %d entries, %v; want %d", len(all), err, len(want))
				}
			})
		}
	}
}

func TestSliceIndexRefusesTruncatedHeader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "blocks.index")
	if err := os.WriteFile(path, []byte{1, 0}, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := openSliceIndex(path, nil); err == nil {
		t.Fatal("a two-byte blocks.index was accepted")
	}
}

func readTestIndex(t *testing.T, sliceNum uint32) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(slicePathFor(getTestDataPath(), sliceNum), "blocks.index"))
	if err != nil {
		t.Skip("Test data not available")
	}
	return data
}

func TestReaderFollowsGrowingSlice(t *testing.T) {
	root := copyTestSlices(t)
	live := slicePathFor(root, 1)
	index := readTestIndex(t, 1)
	data, err := os.ReadFile(filepath.Join(live, "data.log"))
	if err != nil {
		t.Fatal(err)
	}
	full, err := newSliceReader(slicePathFor(getTestDataPath(), 1), 1, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer full.close()

	writing := bytes.Clone(data)
	writing[20] = 0
	entryEnd := func(n int) int {
		_, e := parseBlockIndexEntry(index[4+(n-1)*sliceIndexEntrySize:])
		return int(e.Offset) + 4 + int(e.Size) + 4
	}
	publish := func(n int) {
		if err := os.WriteFile(filepath.Join(live, "data.log"), writing[:entryEnd(n)], 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(live, "blocks.index"), index[:4+n*sliceIndexEntrySize], 0o644); err != nil {
			t.Fatal(err)
		}
	}

	head := uint32(10100)
	publish(150)
	r, err := newSliceReader(live, 1, func() (uint32, bool) { return head, true })
	if err != nil {
		t.Fatal(err)
	}
	defer r.close()
	if _, err := r.readBlockData(head + 1); err == nil {
		t.Fatal("read a block above the published head")
	}
	for _, head = range []uint32{10150, 10151, 12000, 20000} {
		publish(int(head - 10000))
		want, err := full.readBlockData(head)
		if err != nil {
			t.Fatal(err)
		}
		got, err := r.readBlockData(head)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("block %d after growth: %d bytes, %v; want %d bytes", head, len(got), err, len(want))
		}
		entry, _ := full.index.lookup(head)
		if entry.GlobMax >= entry.GlobMin {
			if bn, err := r.binarySearchGlob(entry.GlobMax); err != nil || bn != head {
				t.Fatalf("glob %d after growth to %d: block %d, %v", entry.GlobMax, head, bn, err)
			}
		}
	}
}

func TestSliceIndexMissesBlocksPastALaterGap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "blocks.index")
	if err := os.WriteFile(path, indexEntries(10001, 10002), 0o644); err != nil {
		t.Fatal(err)
	}
	idx, err := openSliceIndex(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer idx.close()
	if err := os.WriteFile(path, indexEntries(10001, 10002, 10004), 0o644); err != nil {
		t.Fatal(err)
	}
	if entry, found := idx.lookup(10003); found {
		t.Fatalf("block 10003 is not in the index, got %+v", entry)
	}
	reopened, err := openSliceIndex(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.close()
	if entry, found := reopened.lookup(10004); !found || entry.Offset != 3 {
		t.Fatalf("block 10004 after reopening: %+v, %v", entry, found)
	}
}
