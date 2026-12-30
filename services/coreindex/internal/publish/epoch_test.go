package publish

import (
	"os"
	"testing"

	"github.com/greymass/roborovski/libraries/coremanifest"
)

func TestResetAllKeepsIdentity(t *testing.T) {
	core, abi := cloneStore(t, crashedWriter(t))
	before, err := coremanifest.ReadManifest(core)
	if err != nil {
		t.Fatal(err)
	}
	p, err := Open(cfgFor(core, abi))
	if err != nil {
		t.Fatal(err)
	}
	res, err := p.ResetAll(nil)
	p.ReleaseLocks()
	if err != nil || len(res.RemovedSlices) != 4 {
		t.Fatalf("result %+v, %v", res, err)
	}
	m, err := coremanifest.ReadManifest(core)
	if err != nil {
		t.Fatal(err)
	}
	want := *before
	want.Epoch++
	want.Head, want.HeadID, want.SliceDataEnd, want.SliceIndexLen, want.ABIDataEnd, want.ABIIndexLen = 0, [32]byte{}, 0, 0, 0, 0
	if *m != want {
		t.Fatalf("manifest %+v, want %+v", m, want)
	}
	e := open(t, core, abi)
	e.write(t, 2, 350)
	e.commit(t)
	e.checkBlocks(t, 350)
	e.close(t)
}

func TestBumpEpochReachesReaders(t *testing.T) {
	core, abi := roots(t)
	e := open(t, core, abi)
	e.write(t, 2, 350)
	e.commit(t)
	before := e.pub.Manifest()
	if err := e.pub.BumpEpoch(); err != nil {
		t.Fatal(err)
	}
	e.close(t)
	m, err := coremanifest.ReadPublished(core)
	if err != nil {
		t.Fatal(err)
	}
	before.Epoch++
	if *m != before {
		t.Fatalf("readers see %+v, want %+v", m, before)
	}
	if _, err := os.Stat(sliceDirOf(core, 0)); err != nil {
		t.Fatal(err)
	}
}
