package follower

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/coremanifest"
	"github.com/greymass/roborovski/libraries/corereader"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func buildStore(t *testing.T, dir string, head uint32) (core, abi string) {
	t.Helper()
	core, abi = filepath.Join(dir, "core"), filepath.Join(dir, "abis")
	w := openWriter(t, core, abi)
	w.write(t, 2, head)
	w.commit(t)
	w.close()
	return core, abi
}

func followABI(t *testing.T, core, abi string) (*Store, *ABICache) {
	t.Helper()
	s := NewStore(core, corereader.QueryReaderOptions(), Hooks{})
	t.Cleanup(func() { s.Close() })
	c := s.FollowABI(abi)
	poll(t, s)
	return s, c
}

func expectABIServed(t *testing.T, s *Store, c *ABICache, head uint32) {
	t.Helper()
	if err := c.Err(); err != nil {
		t.Fatalf("ABI cache not served: %v", err)
	}
	r := c.Reader()
	if r == nil {
		t.Fatal("ABI cache reports ready without a reader")
	}
	last := head - head%37
	got, err := r.Get(uint64(last), head)
	if err != nil || string(got) != fmt.Sprintf(`{"n":%d}`, last) {
		t.Fatalf("ABI of contract %d at block %d: %q, %v", last, head, got, err)
	}
	if _, err := r.Get(uint64(last+37), head+37); err == nil {
		t.Fatalf("ABI of contract %d above the head was served", last+37)
	}
	if g := testutil.ToFloat64(metricABIHead); g != float64(head) {
		t.Fatalf("ABI head gauge %v, want %d", g, head)
	}
	if s.GetHead() != head {
		t.Fatalf("served head %d, want %d", s.GetHead(), head)
	}
}

func expectABIRefused(t *testing.T, s *Store, c *ABICache, target error, path string) {
	t.Helper()
	err := c.Err()
	if err == nil || c.Reader() != nil {
		t.Fatalf("ABI cache served: err = %v", err)
	}
	if target != nil && !errors.Is(err, target) {
		t.Fatalf("err = %v, want %v", err, target)
	}
	if path != "" && !strings.Contains(err.Error(), path) {
		t.Fatalf("err = %v, want it to name %s", err, path)
	}
	if g := testutil.ToFloat64(metricABIHead); g != 0 {
		t.Fatalf("ABI head gauge %v while the cache is not served", g)
	}
	if s.State() != Ready {
		t.Fatalf("core state %s; a refused ABI cache must not change it", s.State())
	}
}

func snapshotFiles(t *testing.T, roots ...string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	for _, root := range roots {
		filepath.Walk(root, func(p string, fi os.FileInfo, err error) error {
			if err != nil || fi.IsDir() {
				return err
			}
			data, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			files[p] = data
			return nil
		})
	}
	return files
}

func expectUnchanged(t *testing.T, before map[string][]byte, roots ...string) {
	t.Helper()
	after := snapshotFiles(t, roots...)
	if len(after) != len(before) {
		t.Fatalf("%d files after following, %d before", len(after), len(before))
	}
	for p, data := range before {
		if !bytes.Equal(after[p], data) {
			t.Fatalf("follower changed %s", p)
		}
	}
}

func TestFollowerServesBoundABICache(t *testing.T) {
	core, abi := buildStore(t, t.TempDir(), 15000)
	s, c := followABI(t, core, abi)
	expectABIServed(t, s, c, 15000)
}

func TestFollowerRefusesAnotherStoresABICache(t *testing.T) {
	coreA, abiA := buildStore(t, t.TempDir(), 15000)
	_, abiB := buildStore(t, t.TempDir(), 15000)
	ma, _ := coremanifest.ReadManifest(coreA)
	mb, _ := coremanifest.ReadManifest(filepath.Dir(abiB) + "/core")
	if ma.ABIIndexLen != mb.ABIIndexLen || ma.ABIDataEnd != mb.ABIDataEnd {
		t.Fatalf("stores differ in ABI extent: %d/%d and %d/%d", ma.ABIIndexLen, ma.ABIDataEnd, mb.ABIIndexLen, mb.ABIDataEnd)
	}
	before := snapshotFiles(t, coreA, abiA, abiB)
	s, c := followABI(t, coreA, abiB)
	expectABIRefused(t, s, c, coremanifest.ErrBindingMismatch, abiB)
	expectUnchanged(t, before, coreA, abiA, abiB)
}

func setChain(t *testing.T, root string, id byte) {
	t.Helper()
	b, err := coremanifest.ReadBinding(root)
	if err != nil {
		t.Fatal(err)
	}
	b.ChainID = [32]byte{}
	if id != 0 {
		b.ChainID[0] = id
	}
	if err := coremanifest.WriteBinding(root, b); err != nil {
		t.Fatal(err)
	}
}

func TestFollowerRefusesABICacheOfAnotherChain(t *testing.T) {
	core, abi := buildStore(t, t.TempDir(), 15000)
	setChain(t, core, 1)
	setChain(t, abi, 2)
	before := snapshotFiles(t, core, abi)
	s, c := followABI(t, core, abi)
	expectABIRefused(t, s, c, coremanifest.ErrBindingMismatch, abi)
	if !strings.Contains(c.Err().Error(), "chain") {
		t.Fatalf("err = %v, want it to name the chain IDs", c.Err())
	}
	expectUnchanged(t, before, core, abi)
}

func TestFollowerAcceptsChainIDRecordedInOneRootWithoutWriting(t *testing.T) {
	core, abi := buildStore(t, t.TempDir(), 15000)
	setChain(t, core, 1)
	setChain(t, abi, 0)
	before := snapshotFiles(t, core, abi)
	s, c := followABI(t, core, abi)
	expectABIServed(t, s, c, 15000)
	expectUnchanged(t, before, core, abi)
}

func TestFollowerReportsMissingABICache(t *testing.T) {
	dir := t.TempDir()
	core, abi := buildStore(t, dir, 15000)
	s, c := followABI(t, core, filepath.Join(dir, "elsewhere"))
	expectABIRefused(t, s, c, coremanifest.ErrBindingMismatch, filepath.Join(dir, "elsewhere"))

	if err := os.Remove(filepath.Join(abi, "abis.dat")); err != nil {
		t.Fatal(err)
	}
	s, c = followABI(t, core, abi)
	expectABIRefused(t, s, c, os.ErrNotExist, filepath.Join(abi, "abis.dat"))
}

func TestFollowerRefusesABICacheShorterThanCommitted(t *testing.T) {
	core, abi := buildStore(t, t.TempDir(), 15000)
	m, err := coremanifest.ReadManifest(core)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(filepath.Join(abi, "abis.dat"), int64(m.ABIDataEnd)-1); err != nil {
		t.Fatal(err)
	}
	s, c := followABI(t, core, abi)
	expectABIRefused(t, s, c, abicache.ErrNotCommitted, abi)

	if err := os.Truncate(filepath.Join(abi, "abis.dat"), int64(m.ABIDataEnd)); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(filepath.Join(abi, "abis.index"), int64(m.ABIIndexLen-1)*20); err != nil {
		t.Fatal(err)
	}
	poll(t, s)
	expectABIRefused(t, s, c, abicache.ErrNotCommitted, abi)
}

func TestFollowerRefusesABICacheWhoseCommittedRecordDiffers(t *testing.T) {
	core, abi := buildStore(t, t.TempDir(), 15000)
	m, err := coremanifest.ReadManifest(core)
	if err != nil {
		t.Fatal(err)
	}
	index, err := os.ReadFile(filepath.Join(abi, "abis.index"))
	if err != nil {
		t.Fatal(err)
	}
	offset := binary.LittleEndian.Uint64(index[(m.ABIIndexLen-1)*20+12:])
	f, err := os.OpenFile(filepath.Join(abi, "abis.dat"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xff}, int64(offset)+4); err != nil {
		t.Fatal(err)
	}
	f.Close()
	s, c := followABI(t, core, abi)
	expectABIRefused(t, s, c, abicache.ErrNotCommitted, abi)
}

func TestFollowerABICacheThroughResetAndReplacement(t *testing.T) {
	dir := t.TempDir()
	core, abi := buildStore(t, dir, 15000)
	s, c := followABI(t, core, abi)
	expectABIServed(t, s, c, 15000)

	// The served view is still epoch 1 when the cache is shortened; the check must wait for the new view.
	resetTo(t, core, abi, 10000)
	c.poll()
	if err := c.Err(); err != nil {
		t.Fatalf("ABI cache refused against the view the reset replaced: %v", err)
	}
	poll(t, s)
	expectABIServed(t, s, c, 10000)

	moved := filepath.Join(dir, "abis-moved")
	if err := os.Rename(abi, moved); err != nil {
		t.Fatal(err)
	}
	_, other := buildStore(t, t.TempDir(), 10000)
	if err := os.Rename(other, abi); err != nil {
		t.Fatal(err)
	}
	poll(t, s)
	expectABIRefused(t, s, c, coremanifest.ErrBindingMismatch, abi)

	if err := os.RemoveAll(abi); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(moved, abi); err != nil {
		t.Fatal(err)
	}
	poll(t, s)
	expectABIServed(t, s, c, 10000)
}
