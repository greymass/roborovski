package appendlog

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func finishedSlice(t *testing.T) (core, dir string) {
	t.Helper()
	core = t.TempDir()
	s, err := NewSliceStore(core, SliceStoreOptions{BlocksPerSlice: 100})
	if err != nil {
		t.Fatal(err)
	}
	for n := uint32(2); n <= 150; n++ {
		data := binary.LittleEndian.AppendUint32(nil, n)
		if err := s.AppendBlock(n, append(data, make([]byte, 36+n%7)...), uint64(n)*2, uint64(n)*2+1, false); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return core, filepath.Join(core, SliceDirName(100, 0))
}

func TestReadFinishedSlice(t *testing.T) {
	core, dir := finishedSlice(t)
	fin, err := ReadFinishedSlice(dir, 100, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := SliceInfo{SliceNum: 0, StartBlock: fin.Info.StartBlock, EndBlock: 100, MaxBlock: 100, BlocksPerSlice: 100, Finalized: true, GlobMin: 4, GlobMax: 201}
	if fin.Info != want || fin.Bounds.Head != 100 || fin.Bounds.SliceIndexLen != 99 || len(fin.LastData) != 42 {
		t.Fatalf("got %+v, %d bytes", fin, len(fin.LastData))
	}
	if err := CheckSliceRecords(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFinishedSlice(filepath.Join(core, SliceDirName(100, 1)), 100, 1); !errors.Is(err, ErrSliceUnfinished) {
		t.Fatalf("the slice being written: %v", err)
	}
	nums, err := SliceNumbers(core, 100)
	if err != nil || len(nums) != 2 || nums[1] != 1 {
		t.Fatalf("slices %v, %v", nums, err)
	}
}

func TestReadFinishedSliceRefusesDamage(t *testing.T) {
	change := func(name string, f func([]byte) []byte) func(*testing.T, string) {
		return func(t *testing.T, dir string) {
			b, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, name), f(b), 0644); err != nil {
				t.Fatal(err)
			}
		}
	}
	for name, damage := range map[string]func(*testing.T, string){
		"short data":  change("data.log", func(b []byte) []byte { return b[:len(b)-1] }),
		"extra data":  change("data.log", func(b []byte) []byte { return append(b, 0) }),
		"last record": change("data.log", func(b []byte) []byte { b[len(b)-10] ^= 1; return b }),
		"short index": change("blocks.index", func(b []byte) []byte { return b[:len(b)-32] }),
		"index entry": change("blocks.index", func(b []byte) []byte { b[4+32*50] ^= 1; return b }),
	} {
		_, dir := finishedSlice(t)
		damage(t, dir)
		if _, err := ReadFinishedSlice(dir, 100, 0); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	_, dir := finishedSlice(t)
	change("data.log", func(b []byte) []byte { b[len(b)/2] ^= 1; return b })(t, dir)
	if CheckSliceRecords(dir) == nil {
		t.Error("a damaged record in the middle passed")
	}
}

func TestPutSliceInfos(t *testing.T) {
	core, dir := finishedSlice(t)
	fin, err := ReadFinishedSlice(dir, 100, 0)
	if err != nil {
		t.Fatal(err)
	}
	third := SliceInfo{SliceNum: 2, StartBlock: 201, EndBlock: 300, MaxBlock: 300, BlocksPerSlice: 100, Finalized: true}
	if err := PutSliceInfos(core, 100, []SliceInfo{third, fin.Info}); err != nil {
		t.Fatal(err)
	}
	infos, err := readSliceInfos(core, 100)
	if err != nil || len(infos) != 3 || infos[0] != fin.Info || infos[1].SliceNum != 1 || infos[2] != third {
		t.Fatalf("got %+v, %v", infos, err)
	}
}

// ROBOROVSKI_REAL_SLICE names the directory of a finished slice that a production writer made.
func TestReadRealSlice(t *testing.T) {
	dir := os.Getenv("ROBOROVSKI_REAL_SLICE")
	if dir == "" {
		t.Skip("ROBOROVSKI_REAL_SLICE is not set")
	}
	h, err := ReadDataLogHeader(filepath.Join(dir, "data.log"))
	if err != nil {
		t.Fatal(err)
	}
	fin, err := ReadFinishedSlice(dir, 10000, (h.EndBlock-1)/10000)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%+v", fin.Info)
}
