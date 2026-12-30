package coresource

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/greymass/roborovski/libraries/coremanifest"
	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
	"github.com/greymass/roborovski/services/coreindex/internal/publish"
	"github.com/klauspost/compress/zstd"
)

// published is a source with one archive, slices 0 to 2, and slices 3 and 4, from a store in the middle of slice 5.
func published(t *testing.T) (root, core string) {
	t.Helper()
	core, root = makeStore(t, storeSpec{head: 53500}), t.TempDir()
	check(t, testPublish(t, core, root, nil))
	return root, core
}

func fileNames(c *Catalog) (names []string) {
	for _, f := range c.Files {
		names = append(names, f.URL)
	}
	return names
}

func sameNames(t *testing.T, got []string, want ...string) {
	t.Helper()
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("the catalog lists %v, want %v", got, want)
	}
}

func TestPublishAndRestore(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	c := readCatalog(t, root)
	sameNames(t, fileNames(c), "archives/0000000001-0000030000.tar.zst", "slices/0000030001-0000040000.tar.zst", "slices/0000040001-0000050000.tar.zst")
	if c.LastBlock != 50000 || c.Publisher.Remove != nil {
		t.Fatalf("catalog ends at %d and removes %v", c.LastBlock, c.Publisher.Remove)
	}

	web := httptest.NewServer(http.FileServer(http.Dir(root)))
	t.Cleanup(web.Close)
	for name, source := range map[string]string{"folder": root, "web": web.URL + "/"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			core := filepath.Join(t.TempDir(), "new", "core")
			res, err := testRestore(t, core, source, nil)
			check(t, err)
			if res.Head != 50000 || res.Downloaded != 5 {
				t.Fatalf("result %+v", res)
			}
			requireStore(t, core, 50000)
			extendStore(t, core, 53000) // a writer goes on from the restored store
			requireStore(t, core, 53000)
		})
	}
}

func TestArchiveIsAnOrdinaryTarZst(t *testing.T) {
	t.Parallel()
	root, core := published(t)
	f, err := os.Open(filepath.Join(root, "jungle4", "archives", "0000000001-0000030000.tar.zst"))
	check(t, err)
	defer f.Close()
	dec, err := zstd.NewReader(f)
	check(t, err)
	defer dec.Close()
	to := t.TempDir()
	tar := exec.Command("tar", "-x", "-C", to)
	tar.Stdin = dec
	if out, err := tar.CombinedOutput(); err != nil {
		t.Fatalf("tar: %v %s", err, out)
	}
	for _, dir := range []string{"history_0000000001-0000010000", "history_0000020001-0000030000"} {
		for _, name := range sliceFiles {
			got, _ := os.ReadFile(filepath.Join(to, dir, name))
			want, err := os.ReadFile(filepath.Join(core, dir, name))
			check(t, err)
			if string(got) != string(want) {
				t.Fatalf("%s/%s differs from the store's", dir, name)
			}
		}
	}
}

func TestSlicesGiveWayToTheirArchive(t *testing.T) {
	t.Parallel()
	root, core := published(t)
	extendStore(t, core, 60100)
	start := time.Now()
	at := func(d time.Duration) func(*PublishOptions) {
		return func(o *PublishOptions) { o.now = func() time.Time { return start.Add(d) } }
	}
	check(t, testPublish(t, core, root, at(0)))
	c := readCatalog(t, root)
	sameNames(t, fileNames(c), "archives/0000000001-0000030000.tar.zst", "archives/0000030001-0000060000.tar.zst")
	old := filepath.Join(root, "jungle4", "slices", "0000030001-0000040000.tar.zst")
	oldCache := filepath.Join(root, "jungle4", "abis", "0000050000.tar.zst")

	check(t, testPublish(t, core, root, at(29*24*time.Hour)))
	if _, err := os.Stat(old); err != nil {
		t.Fatalf("the slice went before 30 days passed: %v", err)
	}
	if _, err := os.Stat(oldCache); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the old ABI cache is still there: %v", err)
	}
	check(t, testPublish(t, core, root, at(31*24*time.Hour)))
	if _, err := os.Stat(old); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the slice is still there after 31 days: %v", err)
	}
	if left := readCatalog(t, root).Publisher.Remove; len(left) != 0 {
		t.Fatalf("the catalog still lists %v for removal", left)
	}
	fresh := filepath.Join(t.TempDir(), "core")
	_, err := testRestore(t, fresh, root, nil)
	check(t, err)
	requireStore(t, fresh, 60000)
}

// A restore that started before the archive replaced its slices finds them gone and takes them from the archive.
func TestRestoreFollowsTheCatalogWhenAFileIsGone(t *testing.T) {
	t.Parallel()
	root, core := published(t)
	oldCatalog, err := os.ReadFile(filepath.Join(root, "jungle4", CatalogName))
	check(t, err)
	extendStore(t, core, 60100)
	check(t, testPublish(t, core, root, nil))
	check(t, os.RemoveAll(filepath.Join(root, "jungle4", "slices")))
	check(t, os.Remove(filepath.Join(root, "jungle4", "abis", "0000050000.tar.zst")))

	var served atomic.Int32
	files := http.FileServer(http.Dir(root))
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, CatalogName) && served.Add(1) == 1 {
			w.Write(oldCatalog)
			return
		}
		files.ServeHTTP(w, r)
	}))
	defer web.Close()
	fresh := filepath.Join(t.TempDir(), "core")
	_, err = testRestore(t, fresh, web.URL, nil)
	check(t, err)
	requireStore(t, fresh, 60000)
}

func TestInterruptedDownloadResumesInsideASlice(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	files := http.FileServer(http.Dir(root))
	var broken, resumed atomic.Int32
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "archives") {
			if broken.Load() > 0 && !strings.HasPrefix(r.Header.Get("Range"), "bytes=0-") {
				resumed.Add(1)
			}
			if broken.Add(1) <= 3 {
				w = &cutWriter{ResponseWriter: w, left: 20000}
			}
		}
		files.ServeHTTP(w, r)
	}))
	defer web.Close()
	core := filepath.Join(t.TempDir(), "core")
	_, err := testRestore(t, core, web.URL, func(o *RestoreOptions) { o.Downloads = 1 })
	check(t, err)
	if resumed.Load() < 3 {
		t.Fatalf("only %d requests asked for the rest of a broken download", resumed.Load())
	}
	requireStore(t, core, 50000)
}

// cutWriter drops the connection after some bytes of the body.
type cutWriter struct {
	http.ResponseWriter
	left int
}

func (w *cutWriter) Write(p []byte) (int, error) {
	if len(p) > w.left {
		w.ResponseWriter.Write(p[:w.left])
		w.ResponseWriter.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
	w.left -= len(p)
	return w.ResponseWriter.Write(p)
}

func TestSourceThatStopsAnswering(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	files := http.FileServer(http.Dir(root))
	var up atomic.Bool
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/slices/") && !up.Load() {
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		files.ServeHTTP(w, r)
	}))
	defer web.Close()
	core := filepath.Join(t.TempDir(), "core")
	_, err := testRestore(t, core, web.URL, nil)
	if err == nil || !strings.Contains(err.Error(), "503") || !strings.Contains(err.Error(), "valid through block 30000") {
		t.Fatalf("got %v", err)
	}
	up.Store(true)
	res, err := testRestore(t, core, web.URL, nil)
	check(t, err)
	if res.Downloaded != 2 {
		t.Fatalf("the second run downloaded %d slices, want the 2 that were missing", res.Downloaded)
	}
	requireStore(t, core, 50000)
}

func flipByte(t *testing.T, path string, at int64) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	check(t, err)
	defer f.Close()
	var b [1]byte
	_, err = f.ReadAt(b[:], at)
	check(t, err)
	b[0] ^= 0x40
	_, err = f.WriteAt(b[:], at)
	check(t, err)
}

func TestDamagedArchiveIsUploadedAgain(t *testing.T) {
	t.Parallel()
	root, store := published(t)
	c := readCatalog(t, root)
	second := c.Files[0].Slices[1]
	flipByte(t, filepath.Join(root, "jungle4", c.Files[0].URL), second.Offset+second.Bytes/2)

	core := filepath.Join(t.TempDir(), "core")
	_, err := testRestore(t, core, root, nil)
	if err == nil || !strings.Contains(err.Error(), "0000000001-0000030000.tar.zst") || !strings.Contains(err.Error(), "valid through block 10000") {
		t.Fatalf("got %v", err)
	}

	check(t, testPublish(t, store, root, func(o *PublishOptions) { o.UploadAgain = []string{"0000000001-0000030000.tar.zst"} }))
	c = readCatalog(t, root)
	sameNames(t, fileNames(c)[:1], "archives/0000000001-0000030000.2.tar.zst")
	if len(c.Publisher.Remove) != 1 || c.Publisher.Remove[0].URL != "archives/0000000001-0000030000.tar.zst" {
		t.Fatalf("listed for removal: %v", c.Publisher.Remove)
	}
	_, err = testRestore(t, core, root, nil)
	check(t, err)
	requireStore(t, core, 50000)

	check(t, testPublish(t, store, root, func(o *PublishOptions) { o.UploadAgain = []string{"0000000001-0000030000.2.tar.zst"} }))
	sameNames(t, fileNames(readCatalog(t, root))[:1], "archives/0000000001-0000030000.3.tar.zst")
	if err := testPublish(t, store, root, func(o *PublishOptions) { o.UploadAgain = []string{"nothing.tar.zst"} }); err == nil {
		t.Fatal("accepted a name the catalog does not list")
	}
}

func TestPublishRefusesADamagedSlice(t *testing.T) {
	t.Parallel()
	core, root := makeStore(t, storeSpec{head: 53500}), t.TempDir()
	flipByte(t, filepath.Join(core, "history_0000030001-0000040000", "data.log"), 5000)
	err := testPublish(t, core, root, nil)
	if err == nil || !strings.Contains(err.Error(), "slice 3 is damaged") {
		t.Fatalf("got %v", err)
	}
	if c := readCatalog(t, root); c.LastBlock != 30000 {
		t.Fatalf("published through block %d, want 30000", c.LastBlock)
	}
	left, _ := filepath.Glob(filepath.Join(root, "jungle4", "slices", "*"))
	if len(left) > 0 {
		t.Fatalf("the damaged slice was left at the source: %v", left)
	}
}

func TestPublishRefusesAnotherHistory(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	for name, spec := range map[string]storeSpec{"branch": {head: 53500, branch: 1}, "chain": {head: 53500, chain: otherChain}} {
		before := readCatalog(t, root)
		if err := testPublish(t, makeStore(t, spec), root, nil); err == nil {
			t.Fatalf("published a store of another %s", name)
		}
		if after := readCatalog(t, root); !after.Updated.Equal(before.Updated) {
			t.Fatalf("a store of another %s changed the catalog", name)
		}
	}
}

func TestSecondPublishChangesNothing(t *testing.T) {
	t.Parallel()
	root, core := published(t)
	before := readCatalog(t, root)
	check(t, testPublish(t, core, root, nil))
	if after := readCatalog(t, root); !after.Updated.Equal(before.Updated) {
		t.Fatal("a run with nothing new uploaded a catalog")
	}
}

// Another server's store publishes on from the first one's files, as epyc1 would in place of nas0.
func TestStandInPublisherContinues(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	check(t, testPublish(t, makeStore(t, storeSpec{head: 60100, writer: 2}), root, nil))
	fresh := filepath.Join(t.TempDir(), "core")
	_, err := testRestore(t, fresh, root, nil)
	check(t, err)
	requireStore(t, fresh, 60000)
}

func TestFullDisk(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	core := filepath.Join(t.TempDir(), "core")
	none := func(string) (uint64, error) { return 1 << 20, nil }
	_, err := testRestore(t, core, root, func(o *RestoreOptions) { o.freeSpace = none })
	if err == nil || !strings.Contains(err.Error(), "the restore needs ") || !strings.Contains(err.Error(), "has 1.0 MB free") || !strings.Contains(err.Error(), "--ignore-free-space") {
		t.Fatalf("got %v", err)
	}
	if coremanifest.HasManifest(core) {
		t.Fatal("a refused restore created a store")
	}

	var written atomic.Int64
	_, err = testRestore(t, core, root, func(o *RestoreOptions) {
		o.freeSpace, o.IgnoreFreeSpace, o.Downloads = none, true, 1
		o.wrapFile = func(w io.Writer) io.Writer { return fullDisk{w, &written, 2_500_000} }
	})
	if !errors.Is(err, syscall.ENOSPC) || !strings.Contains(err.Error(), "valid through block 20000") {
		t.Fatalf("got %v", err)
	}
	work := copyFolder(t, core)
	_, _, err = publish.Recover(publish.Config{CoreRoot: work, ABIRoot: filepath.Join(work, "abis"), SliceSpan: sliceSpan, HeadID: blockID})
	check(t, err)
	requireStore(t, work, 20000)
	_, err = testRestore(t, core, root, nil)
	check(t, err)
	requireStore(t, core, 50000)
}

type fullDisk struct {
	w       io.Writer
	written *atomic.Int64
	limit   int64
}

func (d fullDisk) Write(p []byte) (int, error) {
	if d.written.Add(int64(len(p))) > d.limit {
		return 0, &os.PathError{Op: "write", Path: "test", Err: syscall.ENOSPC}
	}
	return d.w.Write(p)
}

func TestRunningWriterIsRefused(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	core := makeStore(t, storeSpec{head: 25500, writer: 2})
	for _, held := range []string{core, filepath.Join(core, "abis")} {
		lock, err := coremanifest.AcquireWriterLock(held)
		check(t, err)
		_, err = testRestore(t, core, root, nil)
		check(t, lock.Release())
		if !errors.Is(err, coremanifest.ErrLocked) || !strings.Contains(err.Error(), "stop nodeos") {
			t.Fatalf("with %s locked: %v", held, err)
		}
	}
	requireStore(t, core, 25500)
}

func TestContinueAnotherWritersStore(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	for name, c := range map[string]struct {
		spec storeSpec
		kept uint32
	}{
		"inside a slice":                    {storeSpec{head: 25500, writer: 2}, 2},
		"at the end of a finished slice":    {storeSpec{head: 25500, cut: 20000, writer: 2}, 2},
		"at the end of an unmarked slice":   {storeSpec{head: 20000, writer: 2}, 1},
		"at the end of the first, unmarked": {storeSpec{head: 10000, writer: 2}, 0},
		"inside the first one":              {storeSpec{head: 700, writer: 2}, 0},
		"without a manifest":                {storeSpec{head: 25500, writer: 2, legacy: true}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			core := makeStore(t, c.spec)
			kept := filepath.Join(core, "history_0000000001-0000010000", "sha256.txt")
			before, _ := os.ReadFile(kept)
			res, err := testRestore(t, core, root, nil)
			check(t, err)
			if want := int(5 - c.kept); res.Downloaded != want || res.KeptThrough != c.kept*sliceSpan {
				t.Fatalf("result %+v, want %d slices downloaded", res, want)
			}
			if after, _ := os.ReadFile(kept); before != nil && string(after) != string(before) {
				t.Fatal("a finished slice of the store was replaced")
			}
			requireStore(t, core, 50000)
			if b, err := coremanifest.ReadBinding(core); err != nil || b.ChainID != testChain {
				t.Fatalf("binding %+v, %v", b, err)
			}
		})
	}
	t.Run("already ahead", func(t *testing.T) {
		core := makeStore(t, storeSpec{head: 53500, writer: 2})
		res, err := testRestore(t, core, root, nil)
		check(t, err)
		if res.Downloaded != 0 || res.Head != 53500 {
			t.Fatalf("result %+v", res)
		}
		requireStore(t, core, 53500)
	})
}

func TestContinueRefusesAnotherHistory(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	for name, spec := range map[string]storeSpec{
		"branch":                    {head: 25500, writer: 2, branch: 1},
		"branch in the first slice": {head: 700, writer: 2, branch: 1},
		"chain":                     {head: 25500, writer: 2, chain: otherChain},
	} {
		core := makeStore(t, spec)
		before, err := coremanifest.ReadManifest(core)
		check(t, err)
		if _, err := testRestore(t, core, root, nil); err == nil {
			t.Fatalf("continued a store of another %s", name)
		}
		after, err := coremanifest.ReadManifest(core)
		check(t, err)
		if *after != *before {
			t.Fatalf("a refused store of another %s was changed", name)
		}
	}
}

// A kill at every step leaves a store that recovers, holds only the chain's blocks, and that the next run finishes.
func TestContinueSurvivesAKillAtEveryStep(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	killed := errors.New("killed")
	for _, spec := range []storeSpec{{head: 25500, writer: 2}, {head: 700, writer: 2}, {head: 25500, writer: 2, legacy: true}} {
		t.Run(fmt.Sprint(spec.head, spec.legacy), func(t *testing.T) {
			t.Parallel()
			for kill := 1; ; kill++ {
				core := makeStore(t, spec)
				seen, at := 0, ""
				_, err := testRestore(t, core, root, func(o *RestoreOptions) {
					o.hook = func(s restoreStep, num uint32) error {
						if seen++; seen == kill {
							at = fmt.Sprintf("head %d, step %d, slice %d", spec.head, s, num)
							return killed
						}
						return nil
					}
				})
				if err == nil {
					if kill < 5 {
						t.Fatalf("the restore passed only %d steps", kill-1)
					}
					break
				}
				if !errors.Is(err, killed) {
					t.Fatal(err)
				}
				work := copyFolder(t, core)
				m, _, err := publish.Recover(publish.Config{CoreRoot: work, ABIRoot: filepath.Join(work, "abis"), SliceSpan: sliceSpan, HeadID: blockID})
				if err != nil {
					t.Fatalf("%s: a writer cannot start on it: %v", at, err)
				}
				check(t, os.RemoveAll(filepath.Join(work, stagingName)))
				if m.Head > 0 {
					requireStore(t, work, m.Head)
				}
				if m.Head < spec.head/sliceSpan*sliceSpan {
					t.Fatalf("%s: the store fell back to block %d", at, m.Head)
				}
				if _, err = testRestore(t, core, root, nil); err != nil {
					t.Fatalf("%s: the next run failed: %v", at, err)
				}
				requireStore(t, core, 50000)
			}
		})
	}
}

// endingAt is another writer's store whose slices up to head are all marked finished.
func endingAt(head uint32) storeSpec {
	if head%sliceSpan == 0 {
		return storeSpec{head: head + 300, cut: head, writer: 2}
	}
	return storeSpec{head: head, writer: 2}
}

func damage(t *testing.T, core string, num uint32) {
	t.Helper()
	path := filepath.Join(core, appendlog.SliceDirName(sliceSpan, num), "data.log")
	st, err := os.Stat(path)
	check(t, err)
	flipByte(t, path, st.Size()-20) // in the slice's last record
}

func TestReplaceDamagedSlice(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	for name, c := range map[string]struct {
		head    uint32
		damaged []uint32
	}{
		"below the head":   {25500, []uint32{0}},
		"next to the head": {25500, []uint32{1}},
		"holds the head":   {30000, []uint32{2}},
		"several":          {40000, []uint32{1, 3}},
		"the only one":     {10000, []uint32{0}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			core := makeStore(t, endingAt(c.head))
			before, err := coremanifest.ReadManifest(core)
			check(t, err)
			for _, n := range c.damaged {
				damage(t, core, n)
			}
			res, err := testRestore(t, core, root, func(o *RestoreOptions) { o.ReplaceSlices = c.damaged })
			check(t, err)
			if res.Downloaded != len(c.damaged) || res.Head != c.head {
				t.Fatalf("result %+v", res)
			}
			requireStore(t, core, c.head)
			after, err := coremanifest.ReadManifest(core)
			check(t, err)
			if after.Epoch <= before.Epoch {
				t.Fatal("the epoch did not change, so readers would use the old slice's saved positions")
			}
		})
	}
}

func TestDamagedSliceIsNamed(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	core := makeStore(t, storeSpec{head: 25500, writer: 2})
	damage(t, core, 1)
	_, err := testRestore(t, core, root, nil)
	if err == nil || !strings.Contains(err.Error(), "--replace-slice 1") {
		t.Fatalf("got %v", err)
	}
	for _, n := range []uint32{2, 9} {
		if _, err := testRestore(t, core, root, func(o *RestoreOptions) { o.ReplaceSlices = []uint32{n} }); err == nil {
			t.Fatalf("replaced slice %d, which the store has not finished or the source does not have", n)
		}
	}
}

func TestReplaceKeepsTheDamagedSliceUntilItsCopyIsHere(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	c := readCatalog(t, root)
	flipByte(t, filepath.Join(root, "jungle4", c.Files[0].URL), c.Files[0].Slices[1].Offset+100)
	for _, head := range []uint32{25500, 20000} {
		core := makeStore(t, endingAt(head))
		damage(t, core, 1)
		if _, err := testRestore(t, core, root, func(o *RestoreOptions) { o.ReplaceSlices = []uint32{1} }); err == nil {
			t.Fatal("replaced a slice from a damaged file")
		}
		if _, err := os.Stat(filepath.Join(core, "history_0000010001-0000020000", "data.log")); err != nil {
			t.Fatalf("the store's own copy is gone: %v", err)
		}
		if m, _ := coremanifest.ReadManifest(core); m.Head != head {
			t.Fatalf("the store fell back to block %d", m.Head)
		}
	}
}

func TestReplaceSurvivesAKillAtEveryStep(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	killed := errors.New("killed")
	for _, head := range []uint32{25500, 20000} {
		for kill := 1; ; kill++ {
			core := makeStore(t, endingAt(head))
			damage(t, core, 1)
			seen := 0
			_, err := testRestore(t, core, root, func(o *RestoreOptions) {
				o.ReplaceSlices = []uint32{1}
				o.hook = func(restoreStep, uint32) error {
					if seen++; seen == kill {
						return killed
					}
					return nil
				}
			})
			if err == nil {
				break
			}
			if !errors.Is(err, killed) {
				t.Fatal(err)
			}
			// The same command, or a plain restore once the damaged slice is out of the store.
			if _, err = testRestore(t, core, root, func(o *RestoreOptions) { o.ReplaceSlices = []uint32{1} }); err != nil {
				_, err = testRestore(t, core, root, nil)
			}
			if err != nil {
				t.Fatalf("head %d, kill %d: %v", head, kill, err)
			}
			m, err := coremanifest.ReadManifest(core)
			check(t, err)
			requireStore(t, core, m.Head)
			if m.Head < head {
				t.Fatalf("head %d, kill %d: the store ends at block %d", head, kill, m.Head)
			}
		}
	}
}

func TestMissingSliceIsFilledIn(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	core := makeStore(t, storeSpec{head: 35500, writer: 2})
	check(t, os.RemoveAll(filepath.Join(core, "history_0000010001-0000020000")))
	_, err := testRestore(t, core, root, nil)
	check(t, err)
	requireStore(t, core, 50000)
}

// snapshotHost serves a snapshot behind an address that redirects to its permanent name, as EOS Nation does.
func snapshotHost(t *testing.T, current *atomic.Pointer[SnapshotInfo]) (*httptest.Server, *atomic.Int32) {
	var reads, asked atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("/latest", func(w http.ResponseWriter, r *http.Request) {
		if asked.Add(1) == 1 {
			panic(http.ErrAbortHandler)
		}
		http.Redirect(w, r, fmt.Sprintf("/snapshot-%d.bin.zst", current.Load().Block), http.StatusFound)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		s := current.Load()
		enc, _ := zstd.NewWriter(nil)
		http.ServeContent(w, r, "", time.Time{}, strings.NewReader(string(enc.EncodeAll(makeSnapshot(s.ChainID, s.BlockID), nil))))
	})
	web := httptest.NewServer(mux)
	t.Cleanup(web.Close)
	return web, &reads
}

func TestSnapshotWaitsForItsBlock(t *testing.T) {
	t.Parallel()
	root, core := t.TempDir(), makeStore(t, storeSpec{head: 53500})
	var current atomic.Pointer[SnapshotInfo]
	current.Store(&SnapshotInfo{ChainID: testChain, Block: 52000, BlockID: testID(52000, 0)})
	host, reads := snapshotHost(t, &current)
	start := time.Now()
	at := func(d time.Duration) func(*PublishOptions) {
		return func(o *PublishOptions) {
			o.SnapshotURL = host.URL + "/latest"
			o.now = func() time.Time { return start.Add(d) }
		}
	}
	check(t, testPublish(t, core, root, at(0)))
	if c := readCatalog(t, root); c.Snapshot != nil || c.Publisher.SnapshotWaiting == nil {
		t.Fatalf("snapshot %+v is above block %d", c.Snapshot, c.LastBlock)
	}
	res, err := testRestore(t, filepath.Join(t.TempDir(), "core"), root, nil)
	check(t, err)
	if res.SnapshotPath != "" {
		t.Fatalf("restored the snapshot %s", res.SnapshotPath)
	}

	extendStore(t, core, 60100)
	check(t, testPublish(t, core, root, at(2*time.Hour)))
	c := readCatalog(t, root)
	if c.Snapshot == nil || c.Snapshot.Block != 52000 || reads.Load() != 1 {
		t.Fatalf("snapshot %+v after %d downloads", c.Snapshot, reads.Load())
	}

	fresh := filepath.Join(t.TempDir(), "core")
	res, err = testRestore(t, fresh, root, nil)
	check(t, err)
	info, err := readSnapshotFile(res.SnapshotPath)
	check(t, err)
	if info.Block != 52000 || info.ChainID != testChain {
		t.Fatalf("restored %s", info)
	}
	requireStore(t, fresh, 60000)

	current.Store(&SnapshotInfo{ChainID: testChain, Block: 59000, BlockID: testID(59000, 1)})
	if err := testPublish(t, core, root, at(25*time.Hour)); err == nil || !strings.Contains(err.Error(), "not used") {
		t.Fatalf("a snapshot of another branch: %v", err)
	}
	current.Store(&SnapshotInfo{ChainID: otherChain, Block: 58000, BlockID: testID(58000, 0)})
	if err := testPublish(t, core, root, at(50*time.Hour)); err == nil {
		t.Fatal("accepted a snapshot of another chain")
	}
	if c := readCatalog(t, root); c.Snapshot.Block != 52000 {
		t.Fatalf("the catalog names block %d", c.Snapshot.Block)
	}
}

func TestOperatorsOwnSnapshot(t *testing.T) {
	t.Parallel()
	root, _ := published(t)
	for name, c := range map[string]struct {
		chain [32]byte
		id    [32]byte
		want  string
	}{
		"fits":           {testChain, testID(45000, 0), ""},
		"above the end":  {testChain, testID(50001, 0), "above the store's last block 50000"},
		"another chain":  {otherChain, testID(45000, 0), "of chain"},
		"another branch": {testChain, testID(45000, 1), "the store holds"},
	} {
		path := filepath.Join(t.TempDir(), "snapshot.bin")
		check(t, os.WriteFile(path, makeSnapshot(c.chain, c.id), 0644))
		res, err := testRestore(t, filepath.Join(t.TempDir(), "core"), root, func(o *RestoreOptions) { o.Snapshot = path })
		if c.want == "" {
			check(t, err)
			if res.SnapshotPath != path {
				t.Fatalf("%s: result %+v", name, res)
			}
		} else if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s: got %v", name, err)
		}
	}
}

func TestOnlyOnePublishRuns(t *testing.T) {
	t.Parallel()
	root, core := published(t)
	o := PublishOptions{Chain: "jungle4", CatalogTarget: root}
	unlock, err := lockPublish(o)
	check(t, err)
	if err := testPublish(t, core, root, nil); err == nil || !strings.Contains(err.Error(), "another publish") {
		t.Fatalf("got %v", err)
	}
	unlock()
	check(t, testPublish(t, core, root, nil))
}

func TestCancelledPublishKeepsItsProgress(t *testing.T) {
	t.Parallel()
	core, root := makeStore(t, storeSpec{head: 53500}), t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	err := Publish(ctx, PublishOptions{Chain: "jungle4", CoreRoot: core, CatalogTarget: root, archiveSlices: 3, Log: func(format string, args ...any) {
		if strings.HasPrefix(format, "Uploaded") {
			cancel()
		}
	}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if c := readCatalog(t, root); c.LastBlock != 30000 {
		t.Fatalf("published through block %d", c.LastBlock)
	}
}
