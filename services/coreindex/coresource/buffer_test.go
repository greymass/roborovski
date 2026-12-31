package coresource

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/greymass/roborovski/libraries/coremanifest"
)

// The header of segment-0000030541.log in the buffer of a Jungle4 nodeos v1.2.2-robo.2.
const realSegmentHeader = "524242554653454701000000000000008f226a0d43424f19ab87a36b63c516db" +
	"01000000000000004d770000000000000000000000000000000000003f365a46"

const testEntries = "blocks nodeos has applied"

func sealHeader(h []byte) {
	binary.LittleEndian.PutUint32(h[60:], crc32.Checksum(h[:60], crc32.MakeTable(crc32.Castagnoli)))
}

// putSegment writes the buffer segment nodeos would have for the store's head slice.
func putSegment(t *testing.T, core, dir string, change func(h []byte)) string {
	t.Helper()
	h, err := hex.DecodeString(realSegmentHeader)
	check(t, err)
	m, err := coremanifest.ReadManifest(core)
	check(t, err)
	num := m.Head / sliceSpan
	copy(h[16:32], m.CoreUUID[:])
	binary.LittleEndian.PutUint64(h[32:], m.Epoch)
	binary.LittleEndian.PutUint32(h[40:], num)
	if change != nil {
		change(h)
	}
	sealHeader(h)
	check(t, os.MkdirAll(dir, 0755))
	path := filepath.Join(dir, fmt.Sprintf("segment-%010d.log", num))
	check(t, os.WriteFile(path, append(h, testEntries...), 0644))
	return path
}

// segmentEpoch reads a segment as the plugin does at start.
func segmentEpoch(t *testing.T, path string) uint64 {
	t.Helper()
	data, err := os.ReadFile(path)
	check(t, err)
	h := bytes.Clone(data[:64])
	sealHeader(h)
	if !bytes.Equal(h, data[:64]) || string(data[64:]) != testEntries {
		t.Fatalf("%s is damaged, so nodeos would remove it", path)
	}
	return binary.LittleEndian.Uint64(h[32:])
}

func TestReplacedSliceKeepsTheBufferOfNodeos(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	for name, c := range map[string]struct {
		head uint32
		dir  string
	}{
		"below the head":          {25500, ""},
		"holds the head":          {20000, ""},
		"buffer on its own drive": {25500, "elsewhere"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			core := makeStore(t, endingAt(c.head))
			dir := filepath.Join(core, "buffer")
			if c.dir != "" {
				dir = filepath.Join(t.TempDir(), c.dir)
			}
			path := putSegment(t, core, dir, nil)
			_, err := testRestore(t, core, root, func(o *RestoreOptions) {
				o.ReplaceSlices, o.BufferDir = []uint32{1}, ""
				if c.dir != "" {
					o.BufferDir = dir
				}
			})
			check(t, err)
			requireStore(t, core, c.head)
			m, err := coremanifest.ReadManifest(core)
			check(t, err)
			if got := segmentEpoch(t, path); got != m.Epoch {
				t.Fatalf("the segment is at epoch %d and the store at %d, so nodeos would remove it", got, m.Epoch)
			}
		})
	}
}

// A restore that would cost nodeos its blocks says so before it changes anything.
func TestMissingBufferIsReportedBeforeAnyChange(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	fromReset := func(h []byte) { binary.LittleEndian.PutUint64(h[32:], 0) }
	otherStore := func(h []byte) { h[16] ^= 1 }
	for name, c := range map[string]struct {
		segment func(h []byte)
		put     bool
		replace []uint32
		dir     string
		want    string
	}{
		"no buffer":          {nil, false, []uint32{1}, "", "--buffer-dir"},
		"older than a reset": {fromReset, true, []uint32{1}, "", "--buffer-dir"},
		"another store's":    {otherStore, true, []uint32{1}, "", "belongs to store"},
		"wrong folder named": {nil, true, nil, "/nowhere", "--buffer-dir"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			core := makeStore(t, endingAt(25500))
			if c.put {
				putSegment(t, core, filepath.Join(core, "buffer"), c.segment)
			}
			before, err := coremanifest.ReadManifest(core)
			check(t, err)
			_, err = testRestore(t, core, root, func(o *RestoreOptions) { o.ReplaceSlices, o.BufferDir = c.replace, c.dir })
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("got %v", err)
			}
			after, err := coremanifest.ReadManifest(core)
			check(t, err)
			if *after != *before {
				t.Fatal("the refused restore changed the store")
			}
		})
	}
}

func TestStoreThatOnlyGrowsNeedsNoBuffer(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	for name, core := range map[string]string{"new": filepath.Join(t.TempDir(), "core"), "fell behind": makeStore(t, endingAt(25500))} {
		for range 2 {
			if _, err := testRestore(t, core, root, func(o *RestoreOptions) { o.BufferDir = "" }); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		}
		requireStore(t, core, 50000)
	}
}

func TestLongerStoreKeepsTheBufferOfNodeos(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	core := makeStore(t, endingAt(25500))
	path := putSegment(t, core, filepath.Join(core, "buffer"), nil)
	_, err := testRestore(t, core, root, func(o *RestoreOptions) { o.BufferDir = "" })
	check(t, err)
	requireStore(t, core, 50000)
	m, err := coremanifest.ReadManifest(core)
	check(t, err)
	if got := segmentEpoch(t, path); got != m.Epoch {
		t.Fatalf("the segment is at epoch %d and the store at %d", got, m.Epoch)
	}
}

// nodeos removes a segment that is behind the store, so no kill may leave one. It refuses a segment that is ahead and keeps it.
func TestKilledReplaceNeverCostsNodeosItsBuffer(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	killed := errors.New("killed")
	for _, head := range []uint32{25500, 20000} {
		t.Run(fmt.Sprint(head), func(t *testing.T) {
			t.Parallel()
			ahead := 0
			for kill := 1; ; kill++ {
				core := makeStore(t, endingAt(head))
				path := putSegment(t, core, filepath.Join(core, "buffer"), nil)
				seen := 0
				_, err := testRestore(t, core, root, func(o *RestoreOptions) {
					o.ReplaceSlices, o.BufferDir = []uint32{1}, ""
					o.hook = func(restoreStep, uint32) error {
						if seen++; seen == kill {
							return killed
						}
						return nil
					}
				})
				if err != nil && !errors.Is(err, killed) {
					t.Fatal(err)
				}
				m, readErr := coremanifest.ReadManifest(core)
				check(t, readErr)
				switch got := segmentEpoch(t, path); {
				case got < m.Epoch:
					t.Fatalf("kill %d left the segment at epoch %d and the store at %d", kill, got, m.Epoch)
				case got > m.Epoch:
					ahead++
				}
				if err == nil {
					break
				}
				again := func(o *RestoreOptions) { o.ReplaceSlices, o.BufferDir = []uint32{1}, "" }
				if _, err = testRestore(t, core, root, again); err != nil {
					_, err = testRestore(t, core, root, func(o *RestoreOptions) { o.BufferDir = "" })
				}
				if err != nil {
					t.Fatalf("kill %d: %v", kill, err)
				}
				m, readErr = coremanifest.ReadManifest(core)
				check(t, readErr)
				if got := segmentEpoch(t, path); got != m.Epoch {
					t.Fatalf("kill %d: the next run left the segment at epoch %d and the store at %d", kill, got, m.Epoch)
				}
			}
			if ahead == 0 {
				t.Fatal("no kill fell between the buffer and the manifest")
			}
		})
	}
}
