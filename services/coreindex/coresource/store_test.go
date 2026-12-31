package coresource

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/coremanifest"
	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
	"github.com/greymass/roborovski/services/coreindex/internal/publish"
	"github.com/klauspost/compress/zstd"
)

var (
	testChain  = [32]byte{0x73, 0xe4, 1}
	otherChain = [32]byte{0xac, 0xa3, 2}
)

func testID(n uint32, branch byte) (id [32]byte) {
	id = sha256.Sum256([]byte{branch, byte(n), byte(n >> 8), byte(n >> 16)})
	binary.BigEndian.PutUint32(id[:4], n)
	return id
}

// testBlock is an empty block as coreindex stores it. A writer's own timing makes its bytes differ from another writer's.
func testBlock(n uint32, writer, branch byte) []byte {
	b := binary.LittleEndian.AppendUint32(nil, n)
	b = binary.LittleEndian.AppendUint32(b, 1000+uint32(writer))
	id := testID(n, branch)
	b = append(b, id[:]...)
	b = binary.LittleEndian.AppendUint64(b, uint64(n))
	return testEncoder.EncodeAll(append(b, 0, 0, 0, 0, 0), nil)
}

var testEncoder, _ = zstd.NewWriter(nil)

func abiAt(n uint32) (string, bool) {
	return fmt.Sprintf(`{"version":"eosio::abi/1.1","block":%d}`, n), n%3777 == 0
}

type storeSpec struct {
	head   uint32
	writer byte
	branch byte
	chain  [32]byte
	cut    uint32 // reset to the end of this slice after writing, which leaves it finished
	legacy bool   // no manifest, bindings or published view, as before the publication format
}

var (
	builtMu sync.Mutex
	built   = map[storeSpec]string{}
	builtIn string
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "coresource")
	if err != nil {
		panic(err)
	}
	builtIn = dir
	os.Setenv("HOME", dir)
	os.Setenv("XDG_CACHE_HOME", filepath.Join(dir, "cache"))
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// makeStore returns a copy of a store that the coreindex writer code wrote and committed through spec.head.
func makeStore(t *testing.T, spec storeSpec) string {
	t.Helper()
	if spec.chain == ([32]byte{}) {
		spec.chain = testChain
	}
	builtMu.Lock()
	defer builtMu.Unlock()
	from := built[spec]
	if from == "" {
		from = filepath.Join(builtIn, fmt.Sprintf("store-%d", len(built)))
		writeStore(t, from, spec)
		built[spec] = from
	}
	to := filepath.Join(t.TempDir(), "core")
	if err := os.CopyFS(to, os.DirFS(from)); err != nil {
		t.Fatal(err)
	}
	return to
}

func writeStore(t *testing.T, core string, spec storeSpec) {
	t.Helper()
	abi := filepath.Join(core, "abis")
	pub, err := publish.Open(publish.Config{CoreRoot: core, ABIRoot: abi, SliceSpan: sliceSpan, ChainID: spec.chain, HeadID: blockID})
	check(t, err)
	defer pub.Close()
	check(t, pub.Prepare())
	head := pub.Manifest().Head
	store, err := appendlog.NewSliceStore(core, appendlog.SliceStoreOptions{BlocksPerSlice: sliceSpan})
	check(t, err)
	check(t, store.SetCommittedHead(head))
	w, err := abicache.NewWriter(abi)
	check(t, err)
	var batch []appendlog.BlockEntry
	for n := max(head+1, 2); n <= spec.head; n++ {
		batch = append(batch, appendlog.BlockEntry{BlockNum: n, Data: testBlock(n, spec.writer, spec.branch), PreCompressed: true, GlobMin: uint64(n), GlobMax: uint64(n)})
		if text, ok := abiAt(n); ok {
			check(t, w.Write(n, uint64(n%5), []byte(text)))
		}
		if len(batch) == 5000 || n == spec.head {
			check(t, store.AppendBlockBatch(batch))
			batch = nil
		}
	}
	_, err = pub.Commit(store, w)
	check(t, err)
	check(t, store.Close())
	check(t, w.Close())
	dirs, _ := filepath.Glob(filepath.Join(core, "history_*"))
	for _, dir := range dirs {
		data := filepath.Join(dir, "data.log")
		if h, err := appendlog.ReadDataLogHeader(data); err != nil || h.Finalized != 1 {
			continue
		}
		sum, err := appendlog.ComputeFileHash(data)
		check(t, err)
		check(t, os.WriteFile(filepath.Join(dir, "sha256.txt"), []byte(sum+"\n"), 0644))
	}
	if spec.cut > 0 {
		_, err := pub.ResetAfter(spec.cut, nil)
		check(t, err)
	}
	if spec.legacy {
		for _, path := range []string{filepath.Join(core, "control"), coremanifest.BindingPath(core), coremanifest.BindingPath(abi)} {
			check(t, os.RemoveAll(path))
		}
	}
}

// extendStore lets the store's own writer add blocks through head.
func extendStore(t *testing.T, core string, head uint32) {
	t.Helper()
	writeStore(t, core, storeSpec{head: head, writer: 1, chain: testChain})
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// requireStore reads every block and ABI entry back and checks them against what the chain holds.
func requireStore(t *testing.T, core string, head uint32) {
	t.Helper()
	m, err := coremanifest.ReadManifest(core)
	check(t, err)
	if m.Head != head || m.HeadID != testID(head, 0) {
		t.Fatalf("the store ends at block %d (%x), want %d", m.Head, m.HeadID[:4], head)
	}
	p, err := coremanifest.ReadPublished(core)
	check(t, err)
	if *p != *m {
		t.Fatalf("readers see block %d, epoch %d; the manifest is at block %d, epoch %d", p.Head, p.Epoch, m.Head, m.Epoch)
	}
	store, err := appendlog.NewSliceStore(core, appendlog.SliceStoreOptions{BlocksPerSlice: sliceSpan})
	check(t, err)
	defer store.Close()
	check(t, store.SetCommittedHead(m.Head))
	for n := uint32(2); n <= head; n++ {
		if n%53 != 0 && n%sliceSpan > 1 && n != head { // every slice's index is checked whole below
			continue
		}
		b, err := store.GetBlock(n)
		if err != nil {
			t.Fatalf("block %d: %v", n, err)
		}
		if id := testID(n, 0); binary.LittleEndian.Uint32(b) != n || !bytes.Equal(b[8:40], id[:]) {
			t.Fatalf("block %d reads back as block %d", n, binary.LittleEndian.Uint32(b))
		}
	}
	infos := store.GetSliceInfos()
	if want := int(head+sliceSpan-1) / sliceSpan; len(infos) != want {
		t.Fatalf("slices.json lists %d slices, want %d", len(infos), want)
	}
	for i, info := range infos {
		if info.SliceNum != uint32(i) || (info.EndBlock < head && !info.Finalized) {
			t.Fatalf("slices.json entry %d is %+v", i, info)
		}
		if info.Finalized {
			if _, err := appendlog.ReadFinishedSlice(filepath.Join(core, appendlog.SliceDirName(sliceSpan, info.SliceNum)), sliceSpan, info.SliceNum); err != nil {
				t.Fatal(err)
			}
		}
	}
	r, err := abicache.NewReader(filepath.Join(core, "abis"))
	check(t, err)
	defer r.Close()
	want := uint32(0)
	for n := uint32(1); n <= head; n++ {
		if _, ok := abiAt(n); ok {
			want++
		}
	}
	if m.ABIIndexLen != want {
		t.Fatalf("the manifest commits %d ABI entries, want %d", m.ABIIndexLen, want)
	}
	check(t, abicache.VerifyCommitted(core, filepath.Join(core, "abis"), m))
	data, err := os.ReadFile(filepath.Join(core, "abis", "abis.dat"))
	check(t, err)
	if uint64(len(data)) != m.ABIDataEnd {
		t.Fatalf("abis.dat holds %d bytes, the manifest commits %d", len(data), m.ABIDataEnd)
	}
	if left, _ := filepath.Glob(filepath.Join(core, stagingName)); len(left) > 0 {
		t.Fatal("the staging folder is still there")
	}
}

func testPublish(t *testing.T, core, to string, change func(*PublishOptions)) error {
	t.Helper()
	o := PublishOptions{Chain: "jungle4", CoreRoot: core, CatalogTarget: to, Agent: "test", Log: t.Logf, archiveSlices: 3, retryWait: time.Millisecond}
	if change != nil {
		change(&o)
	}
	return Publish(context.Background(), o)
}

func testRestore(t *testing.T, core, from string, change func(*RestoreOptions)) (*RestoreResult, error) {
	t.Helper()
	o := RestoreOptions{Chain: "jungle4", CoreRoot: core, Source: from, BufferDir: NoBuffer, Downloads: 3, Agent: "test", Log: t.Logf, retryWait: time.Millisecond}
	if change != nil {
		change(&o)
	}
	return Restore(context.Background(), o)
}

func readCatalog(t *testing.T, root string) *Catalog {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, "jungle4", CatalogName))
	check(t, err)
	c, err := ParseCatalog(data)
	check(t, err)
	return c
}

func copyFolder(t *testing.T, from string) string {
	t.Helper()
	to := filepath.Join(t.TempDir(), "copy")
	check(t, os.CopyFS(to, os.DirFS(from)))
	return to
}
