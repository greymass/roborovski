package corereader

import (
	"path/filepath"
	"testing"
)

func TestActionsStayFindableAfterTheirSliceCloses(t *testing.T) {
	root := copyTestSlices(t)
	publishHead(t, root, 1, 15000)
	sr, err := NewSliceReaderWithOptions(root, QueryReaderOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer sr.Close()

	// A store with three or more slices builds this index itself; it is what pins slice 1's reader.
	s0 := sr.GetSliceInfos()[0]
	sr.globRangeIndex = &GlobRangeIndex{ranges: []SliceGlobRange{{SliceNum: 0, MinGlob: s0.GlobMin, MaxGlob: s0.GlobMax}}, totalSlices: 1}

	before := sr.GetSliceInfos()[1].GlobMax
	if _, err := sr.GetBlockByGlob(before); err != nil {
		t.Fatal(err)
	}

	publishHead(t, root, 1, 25000)
	if _, _, err := sr.GetStateProps(true); err != nil {
		t.Fatal(err)
	}

	end, _, globMax, err := findLastBlockInIndex(filepath.Join(slicePathFor(root, 1), "blocks.index"))
	if err != nil {
		t.Fatal(err)
	}
	if info := sr.GetSliceInfos()[1]; info.EndBlock != end || info.GlobMax != globMax || !info.Finalized {
		t.Errorf("closed slice = %+v, want EndBlock %d, GlobMax %d, finalized", info, end, globMax)
	}
	for _, glob := range []uint64{before + 1, (before + globMax) / 2, globMax} {
		if _, _, err := sr.GetActionsByGlobalSeqs([]uint64{glob}); err != nil {
			t.Errorf("global sequence %d: %v", glob, err)
		}
	}
}
