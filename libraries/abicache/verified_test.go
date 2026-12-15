package abicache

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/coremanifest"
)

type testStore struct {
	core, abi string
	binding   coremanifest.Binding
	manifest  coremanifest.Manifest
}

func makeStore(t *testing.T, dir string, chain byte, abis ...string) *testStore {
	t.Helper()
	s := &testStore{core: filepath.Join(dir, "core"), abi: filepath.Join(dir, "abis")}
	if err := os.MkdirAll(s.core, 0755); err != nil {
		t.Fatal(err)
	}
	writeABIs(t, s.abi, abis...)
	coreUUID, _ := coremanifest.NewUUID()
	abiUUID, _ := coremanifest.NewUUID()
	s.binding = coremanifest.Binding{Role: coremanifest.RoleCore, CoreUUID: coreUUID, ABIUUID: abiUUID, SliceSpan: 10000}
	s.binding.ChainID[0] = chain
	s.writeBindings(t, s.binding.ChainID, s.binding.ChainID)
	st, err := os.Stat(filepath.Join(s.abi, "abis.dat"))
	if err != nil {
		t.Fatal(err)
	}
	s.manifest = coremanifest.Manifest{CoreUUID: coreUUID, ABIUUID: abiUUID, Epoch: 1, Head: 100,
		ABIIndexLen: uint32(len(abis)), ABIDataEnd: uint64(st.Size())}
	s.publish(t, s.manifest)
	return s
}

func (s *testStore) writeBindings(t *testing.T, coreChain, abiChain [32]byte) {
	t.Helper()
	c, a := s.binding, s.binding
	c.ChainID, a.ChainID, a.Role = coreChain, abiChain, coremanifest.RoleABI
	if err := coremanifest.WriteBinding(s.core, &c); err != nil {
		t.Fatal(err)
	}
	if err := coremanifest.WriteBinding(s.abi, &a); err != nil {
		t.Fatal(err)
	}
}

func (s *testStore) publish(t *testing.T, m coremanifest.Manifest) {
	t.Helper()
	if err := coremanifest.WriteManifest(s.core, &m); err != nil {
		t.Fatal(err)
	}
	if err := coremanifest.WritePublished(s.core, &m); err != nil {
		t.Fatal(err)
	}
}

type stateLog struct{ states []VerifiedState }

func (l *stateLog) record(s VerifiedState, _ string) { l.states = append(l.states, s) }

func verify(t *testing.T, core, abi string) (*Verified, *stateLog) {
	t.Helper()
	l := &stateLog{}
	v := NewVerified(core, abi, l.record)
	t.Cleanup(v.Close)
	return v, l
}

func expectServed(t *testing.T, v *Verified, want VerifiedState, abi string) {
	t.Helper()
	if v.State() != want || v.Err() != nil {
		t.Fatalf("state %s, err %v; want %s", v.State(), v.Err(), want)
	}
	r := v.Reader()
	if r == nil {
		t.Fatal("served cache has no reader")
	}
	got, err := r.Get(7, 100)
	if err != nil || string(got) != abi {
		t.Fatalf("Get: %q, %v; want %q", got, err, abi)
	}
}

func expectRefused(t *testing.T, v *Verified, contains ...string) {
	t.Helper()
	if v.State() != NotServed || v.Err() == nil {
		t.Fatalf("state %s, err %v; want not_ready", v.State(), v.Err())
	}
	if v.Reader() != nil {
		t.Fatal("refused cache still has a reader")
	}
	for _, c := range contains {
		if !strings.Contains(v.Err().Error(), c) {
			t.Fatalf("error %q does not name %q", v.Err(), c)
		}
	}
}

func TestVerifiedServesBoundCache(t *testing.T) {
	s := makeStore(t, t.TempDir(), 1, `{"v":"a"}`, `{"v":"b"}`)
	v, l := verify(t, s.core, s.abi)
	expectServed(t, v, Served, `{"v":"b"}`)
	v.Poll()
	if len(l.states) != 1 || l.states[0] != Served {
		t.Fatalf("reported %v; want one ready", l.states)
	}
}

func TestVerifiedRefusesAnotherStoresCacheWithTheSameExtent(t *testing.T) {
	a := makeStore(t, t.TempDir(), 1, `{"v":"a"}`, `{"v":"b"}`)
	b := makeStore(t, t.TempDir(), 1, `{"v":"x"}`, `{"v":"y"}`)
	if a.manifest.ABIIndexLen != b.manifest.ABIIndexLen || a.manifest.ABIDataEnd != b.manifest.ABIDataEnd {
		t.Fatal("stores must commit the same ABI extent")
	}
	v, _ := verify(t, a.core, b.abi)
	expectRefused(t, v, a.core, b.abi, coremanifest.FormatUUID(a.binding.CoreUUID), coremanifest.FormatUUID(b.binding.CoreUUID))
	if !errors.Is(v.Err(), coremanifest.ErrBindingMismatch) {
		t.Fatalf("err %v; want a binding mismatch", v.Err())
	}
}

func TestVerifiedRefusesMismatchedChainIDs(t *testing.T) {
	s := makeStore(t, t.TempDir(), 1, `{"v":"a"}`)
	var other [32]byte
	other[0] = 2
	s.writeBindings(t, s.binding.ChainID, other)
	v, _ := verify(t, s.core, s.abi)
	expectRefused(t, v, "different chain IDs")
}

func TestVerifiedAcceptsChainIDInOneRootWithoutWriting(t *testing.T) {
	s := makeStore(t, t.TempDir(), 1, `{"v":"a"}`)
	s.writeBindings(t, s.binding.ChainID, [32]byte{})
	before, err := os.ReadFile(coremanifest.BindingPath(s.abi))
	if err != nil {
		t.Fatal(err)
	}
	v, _ := verify(t, s.core, s.abi)
	expectServed(t, v, Served, `{"v":"a"}`)
	after, err := os.ReadFile(coremanifest.BindingPath(s.abi))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("the check rewrote the ABI binding")
	}
}

func TestVerifiedRefusesMissingCacheUntilRestored(t *testing.T) {
	s := makeStore(t, t.TempDir(), 1, `{"v":"a"}`)
	moved := s.abi + ".moved"
	if err := os.Rename(s.abi, moved); err != nil {
		t.Fatal(err)
	}
	v, _ := verify(t, s.core, s.abi)
	expectRefused(t, v, s.abi)

	if err := os.Rename(moved, s.abi); err != nil {
		t.Fatal(err)
	}
	dat := filepath.Join(s.abi, "abis.dat")
	if err := os.Rename(dat, dat+".moved"); err != nil {
		t.Fatal(err)
	}
	v.Poll()
	expectRefused(t, v, "abis.dat")

	if err := os.Rename(dat+".moved", dat); err != nil {
		t.Fatal(err)
	}
	v.Poll()
	expectServed(t, v, Served, `{"v":"a"}`)
}

func TestVerifiedRefusesCacheShorterThanCommitted(t *testing.T) {
	s := makeStore(t, t.TempDir(), 1, `{"v":"a"}`)
	m := s.manifest
	m.ABIIndexLen++
	m.ABIDataEnd += 64
	s.publish(t, m)
	v, _ := verify(t, s.core, s.abi)
	expectRefused(t, v, "the manifest commits")
	if !errors.Is(v.Err(), ErrNotCommitted) {
		t.Fatalf("err %v; want ErrNotCommitted", v.Err())
	}
}

func TestVerifiedWithdrawsReplacedCache(t *testing.T) {
	a := makeStore(t, t.TempDir(), 1, `{"v":"a"}`)
	b := makeStore(t, t.TempDir(), 1, `{"v":"x"}`)
	v, l := verify(t, a.core, a.abi)
	expectServed(t, v, Served, `{"v":"a"}`)
	old := v.Reader()

	kept := a.abi + ".kept"
	if err := os.Rename(a.abi, kept); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(b.abi, a.abi); err != nil {
		t.Fatal(err)
	}
	v.Poll()
	expectRefused(t, v, coremanifest.FormatUUID(b.binding.CoreUUID))
	if _, err := old.Get(7, 100); err == nil {
		t.Fatal("the withdrawn reader still answers")
	}

	if err := os.Rename(a.abi, b.abi); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(kept, a.abi); err != nil {
		t.Fatal(err)
	}
	v.Poll()
	expectServed(t, v, Served, `{"v":"a"}`)
	want := []VerifiedState{Served, NotServed, Served}
	if len(l.states) != len(want) {
		t.Fatalf("reported %v; want %v", l.states, want)
	}
	for i := range want {
		if l.states[i] != want[i] {
			t.Fatalf("reported %v; want %v", l.states, want)
		}
	}
}

func expectUnverifiable(t *testing.T, v *Verified, contains string) {
	t.Helper()
	expectRefused(t, v, contains)
	if !errors.Is(v.Err(), ErrUnverifiable) {
		t.Fatalf("error %q is not ErrUnverifiable", v.Err())
	}
}

func TestVerifiedRefusesStreamSource(t *testing.T) {
	s := makeStore(t, t.TempDir(), 1, `{"v":"a"}`, `{"v":"b"}`)
	v, l := verify(t, "", s.abi)
	expectUnverifiable(t, v, "not a local store")
	v.Poll()
	if len(l.states) != 1 || l.states[0] != NotServed {
		t.Fatalf("reported %v; want one not_ready", l.states)
	}
}

func TestVerifiedChecksOnceStoreGainsManifest(t *testing.T) {
	core, abi := filepath.Join(t.TempDir(), "core"), filepath.Join(t.TempDir(), "abis")
	if err := os.MkdirAll(core, 0755); err != nil {
		t.Fatal(err)
	}
	writeABIs(t, abi, `{"v":"a"}`)
	v, _ := verify(t, core, abi)
	expectUnverifiable(t, v, "no manifest")

	if err := coremanifest.WriteManifest(core, &coremanifest.Manifest{Epoch: 1, Head: 100, ABIIndexLen: 1}); err != nil {
		t.Fatal(err)
	}
	if err := coremanifest.WritePublished(core, &coremanifest.Manifest{Epoch: 1, Head: 100, ABIIndexLen: 1}); err != nil {
		t.Fatal(err)
	}
	v.Poll()
	expectRefused(t, v, "no binding")
	if errors.Is(v.Err(), ErrUnverifiable) {
		t.Fatal("a store with a manifest is checkable")
	}
}

func TestVerifiedNilIsNotConfigured(t *testing.T) {
	var v *Verified
	if v.Reader() != nil || !errors.Is(v.Err(), ErrNotConfigured) || v.State() != NotServed {
		t.Fatal("a nil Verified must report no cache")
	}
	v.Close()
}
