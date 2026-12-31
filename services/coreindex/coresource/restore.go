package coresource

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/coremanifest"
	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
	"github.com/greymass/roborovski/services/coreindex/internal/preflight"
	"github.com/greymass/roborovski/services/coreindex/internal/publish"
)

const (
	stagingName    = ".restore"
	commitInterval = 5 * time.Second
)

type RestoreOptions struct {
	Chain           string
	Source          string
	CoreRoot        string
	ABIRoot         string
	SnapshotDir     string
	Snapshot        string // the operator's own snapshot file, in place of the catalog's
	BufferDir       string // the writer plugin's buffer (default: buffer in core storage), or NoBuffer
	ReplaceSlices   []uint32
	Downloads       int
	IgnoreFreeSpace bool
	Agent           string
	Log             func(format string, args ...any)

	retryWait time.Duration
	freeSpace func(path string) (uint64, error)
	hook      func(step restoreStep, slice uint32) error
	wrapFile  func(io.Writer) io.Writer
}

type restoreStep int

const (
	stepStaged    restoreStep = iota + 1 // the finished copy of the unfinished slice is downloaded
	stepReset                            // the store ends at its last finished slice
	stepABICache                         // ABI entries above the old end are in place, not committed
	stepPlaced                           // a slice is in place, not committed
	stepCommitted                        // the manifest covers it
	stepOldMoved                         // a damaged slice is out of the way and its copy is not in place
	stepReplaced                         // the copy is in place
	stepBuffer                           // the buffer of nodeos has the next epoch and the store does not
)

type RestoreResult struct {
	Head         uint32
	KeptThrough  uint32 // last block the store already held
	Downloaded   int
	KeptBuffer   bool // nodeos can continue from its own state
	SnapshotPath string
	Snapshot     *SnapshotInfo
}

type restorer struct {
	o       RestoreOptions
	src     *source
	pub     *publish.Publisher
	buffer  *nodeosBuffer
	staging string
	res     RestoreResult

	mu      sync.Mutex
	catalog *Catalog
	abiFor  uint32 // last block of the downloaded ABI cache
}

// Restore leaves a store that ends at the source's last block or later, and a nodeos snapshot that starts on it.
func Restore(ctx context.Context, o RestoreOptions) (*RestoreResult, error) {
	if err := o.defaults(); err != nil {
		return nil, err
	}
	r := &restorer{o: o, src: openSource(o.Source, o.Downloads, o.Agent, o.retryWait), staging: filepath.Join(o.CoreRoot, stagingName)}
	var err error
	if r.catalog, err = r.src.catalog(ctx, o.Chain); err != nil {
		return nil, err
	}
	chain, err := parseHash(r.catalog.ChainID)
	if err != nil {
		return nil, err
	}
	r.pub, err = publish.Open(publish.Config{CoreRoot: o.CoreRoot, ABIRoot: o.ABIRoot, SliceSpan: sliceSpan, ChainID: chain, HeadID: blockID, BeforeEpoch: r.keepBuffer})
	if errors.Is(err, coremanifest.ErrLocked) {
		return nil, fmt.Errorf("%w; stop nodeos and every Roborovski service of this store first", err)
	}
	if err != nil {
		return nil, err
	}
	defer r.pub.Close()

	p, err := r.plan()
	if err != nil {
		return nil, err
	}
	if err := r.findBuffer(p); err != nil {
		return nil, err
	}
	if err := r.checkSpace(p); err != nil {
		return nil, err
	}
	if err := r.clearStaging(); err != nil {
		return nil, err
	}
	if len(o.ReplaceSlices) > 0 {
		err = r.replaceNamed(ctx, p)
	} else {
		err = r.extend(ctx, p)
	}
	if err != nil {
		return nil, r.explain(err)
	}
	if err := os.RemoveAll(r.staging); err != nil {
		return nil, err
	}
	r.res.Head = r.pub.Manifest().Head
	if len(o.ReplaceSlices) == 0 {
		if err := r.fetchSnapshot(ctx); err != nil {
			return nil, r.explain(err)
		}
	}
	return &r.res, r.preflight()
}

func (o *RestoreOptions) defaults() error {
	if err := checkChainName(o.Chain); err != nil {
		return err
	}
	if o.CoreRoot == "" {
		return errors.New("a restore needs a path for core storage")
	}
	var err error
	if o.CoreRoot, err = filepath.Abs(o.CoreRoot); err != nil {
		return err
	}
	if o.ABIRoot == "" {
		o.ABIRoot = filepath.Join(o.CoreRoot, "abis")
	}
	if o.ABIRoot, err = filepath.Abs(o.ABIRoot); err != nil {
		return err
	}
	if o.SnapshotDir == "" {
		o.SnapshotDir = filepath.Join(filepath.Dir(o.CoreRoot), "snapshots")
	}
	if o.Source == "" {
		o.Source = DefaultSource
	}
	if o.Downloads <= 0 {
		o.Downloads = 64
	}
	if o.Log == nil {
		o.Log = func(string, ...any) {}
	}
	if o.retryWait == 0 {
		o.retryWait = time.Second
	}
	if o.freeSpace == nil {
		o.freeSpace = freeSpace
	}
	if o.hook == nil {
		o.hook = func(restoreStep, uint32) error { return nil }
	}
	slices.Sort(o.ReplaceSlices)
	o.ReplaceSlices = slices.Compact(o.ReplaceSlices)
	return nil
}

// plan is what the store lacks, found without changing it.
type plan struct {
	head     uint32   // the store's committed head
	keep     uint32   // finished slices the store holds
	swap     []uint32 // slices below keep that are missing or named for replacement
	fetch    []uint32 // slices from keep on
	complete bool     // the store already reaches the source's last block
}

func (r *restorer) plan() (*plan, error) {
	p := &plan{}
	nums, err := appendlog.SliceNumbers(r.o.CoreRoot, sliceSpan)
	if err != nil {
		return nil, err
	}
	headID := [32]byte{}
	if r.pub.Adopting() {
		a, _, _, err := publish.AdoptionBoundary(r.o.CoreRoot, r.o.ABIRoot, sliceSpan)
		if err != nil {
			return nil, err
		}
		if p.head = a.Head; p.head > 0 {
			if headID, err = blockID(a.HeadData); err != nil {
				return nil, err
			}
		}
	} else {
		m := r.pub.Manifest()
		if m.ABIFloor > 0 {
			return nil, fmt.Errorf("the ABI cache of %s starts at block %d; a restore continues only a store with the chain's full history, so give it an empty folder", r.o.CoreRoot, m.ABIFloor)
		}
		p.head, headID = m.Head, m.HeadID
	}
	have := make(map[uint32]bool, len(nums))
	for _, n := range nums {
		have[n] = true
	}
	published := r.catalog.sliceCount()
	p.keep = p.head / sliceSpan
	if p.head > 0 && p.head%sliceSpan == 0 && have[p.keep-1] {
		// coreindex marks a slice finished when it starts the next one, so a store that stops at a slice's last block has not marked it.
		h, err := appendlog.ReadDataLogHeader(filepath.Join(r.sliceDir(p.keep-1), "data.log"))
		if err != nil {
			return nil, fmt.Errorf("slice %d: %w", p.keep-1, err)
		}
		if h.Finalized != 1 {
			p.keep--
		}
	}
	p.complete = p.head >= r.catalog.LastBlock

	named := r.o.ReplaceSlices
	if len(named) > 0 {
		last := named[len(named)-1]
		switch {
		case last >= published:
			return nil, fmt.Errorf("the source has no slice %d; its last one is %d", last, published-1)
		case last >= p.keep:
			return nil, fmt.Errorf("slice %d is not finished in %s, which ends at block %d; a restore without --replace-slice downloads it", last, r.o.CoreRoot, p.head)
		}
		if p.head > 0 && !have[0] {
			return nil, fmt.Errorf("%s has no slice 0; run a restore without --replace-slice", r.o.CoreRoot)
		}
		p.swap = named
		return p, r.checkMeeting(p, headID)
	}

	for n := range p.keep {
		if !have[n] {
			if n >= published {
				return nil, fmt.Errorf("%s has no slice %d and the source does not have it", r.o.CoreRoot, n)
			}
			p.swap = append(p.swap, n)
		}
	}
	if len(p.swap) > 0 && p.swap[0] == 0 {
		return nil, fmt.Errorf("%s holds no blocks from the start of the chain; a restore continues only a store with the chain's full history, so give it an empty folder", r.o.CoreRoot)
	}
	for n := p.keep; n < published; n++ {
		p.fetch = append(p.fetch, n)
	}
	return p, r.checkMeeting(p, headID)
}

// checkMeeting compares block IDs at the newest slice that both the store and the source hold whole.
func (r *restorer) checkMeeting(p *plan, headID [32]byte) error {
	for n := min(p.keep, r.catalog.sliceCount()); n > 0; n-- {
		if slices.Contains(p.swap, n-1) {
			continue
		}
		end := n * sliceSpan
		id := headID
		if end != p.head {
			fin, err := appendlog.ReadFinishedSlice(filepath.Join(r.o.CoreRoot, appendlog.SliceDirName(sliceSpan, n-1)), sliceSpan, n-1)
			if err != nil {
				return fmt.Errorf("slice %d of the store is damaged; download a good copy with --replace-slice %d: %w", n-1, n-1, err)
			}
			if id, err = blockID(fin.LastData); err != nil {
				return err
			}
		}
		if _, s := r.catalog.find(n - 1); s.LastBlockID != hex.EncodeToString(id[:]) {
			return fmt.Errorf("block %d is %x in %s and %s at the source; they hold different histories and nothing was changed", end, id, r.o.CoreRoot, s.LastBlockID)
		}
		return nil
	}
	return nil
}

// findBuffer looks for the blocks nodeos needs to continue from its own state, when this run will change the epoch.
func (r *restorer) findBuffer(p *plan) error {
	unfinished := !p.complete && p.head != p.keep*sliceSpan
	if r.o.BufferDir == NoBuffer || r.pub.Adopting() || (len(p.swap) == 0 && !unfinished) {
		return nil
	}
	dir := r.o.BufferDir
	if dir == "" {
		dir = filepath.Join(r.o.CoreRoot, "buffer")
	}
	m := r.pub.Manifest()
	r.buffer = &nodeosBuffer{dir: dir, store: m.CoreUUID}
	found, err := r.buffer.holdsBlocks(m.Epoch)
	if err != nil {
		return fmt.Errorf("the buffer of nodeos: %w", err)
	}
	r.res.KeptBuffer = found
	// A store that only grows ends above the blocks nodeos waits for, so it does not need them.
	if !found && (len(p.swap) > 0 || r.o.BufferDir != "") {
		return fmt.Errorf("%s holds no blocks that nodeos could continue from, and nothing was changed. If nodeos has a roborovski-writer-buffer-dir, name it with --buffer-dir. If nodeos does not write this store, or you will start it from a snapshot, use --buffer-dir %s", dir, NoBuffer)
	}
	return nil
}

// keepBuffer runs before every change of the epoch.
func (r *restorer) keepBuffer(next uint64) error {
	if r.buffer == nil {
		return nil
	}
	if err := r.buffer.carry(next); err != nil {
		return fmt.Errorf("the buffer of nodeos: %w", err)
	}
	return r.step(stepBuffer, 0)
}

func (r *restorer) checkSpace(p *plan) error {
	need := uint64(0)
	for _, n := range append(slices.Clone(p.swap), p.fetch...) {
		_, s := r.catalog.find(n)
		need += uint64(s.Size)
	}
	if len(p.fetch) > 0 {
		need += 2 * uint64(r.catalog.ABICache.Size)
	}
	snapshot := uint64(0)
	if len(r.o.ReplaceSlices) == 0 && r.o.Snapshot == "" && r.catalog.Snapshot != nil {
		snapshot = uint64(r.catalog.Snapshot.Size)
	}
	if sameFileSystem(r.o.CoreRoot, r.o.SnapshotDir) {
		return r.checkFree(r.o.CoreRoot, need+snapshot)
	}
	return errors.Join(r.checkFree(r.o.CoreRoot, need), r.checkFree(r.o.SnapshotDir, snapshot))
}

func (r *restorer) checkFree(path string, need uint64) error {
	free, err := r.o.freeSpace(path)
	if err != nil {
		return fmt.Errorf("free space of %s: %w", path, err)
	}
	if need == 0 || free >= need {
		return nil
	}
	if r.o.IgnoreFreeSpace {
		r.o.Log("The restore needs %s and %s has %s free; continuing as asked", gigabytes(int64(need)), path, gigabytes(int64(free)))
		return nil
	}
	return fmt.Errorf("the restore needs %s and %s has %s free; a compressed file system can hold it in less, and --ignore-free-space restores anyway", gigabytes(int64(need)), path, gigabytes(int64(free)))
}

func (r *restorer) clearStaging() error {
	if err := os.RemoveAll(r.staging); err != nil {
		return err
	}
	return os.MkdirAll(r.staging, 0755)
}

func (r *restorer) sliceDir(num uint32) string {
	return filepath.Join(r.o.CoreRoot, appendlog.SliceDirName(sliceSpan, num))
}

// extend fills holes, replaces the unfinished slice and appends slices until the source has no newer one.
func (r *restorer) extend(ctx context.Context, p *plan) error {
	r.res.KeptThrough = p.head
	if r.pub.Adopting() {
		if err := r.pub.Prepare(); err != nil {
			return err
		}
	}
	var ready *staged
	if !p.complete && p.head != p.keep*sliceSpan {
		var err error
		if ready, err = r.stageUnfinished(ctx, p); err != nil {
			return err
		}
		if err := r.stageABICache(ctx); err != nil {
			return err
		}
		if err := r.removeAbove(p.keep); err != nil {
			return err
		}
		r.res.KeptThrough = p.keep * sliceSpan
	}
	if err := r.pub.Prepare(); err != nil {
		return err
	}
	if err := r.swap(ctx, p.swap); err != nil {
		return err
	}
	if p.complete {
		r.o.Log("The store already holds every block the source has, through block %d", p.head)
		return nil
	}
	for {
		if err := r.stageABICache(ctx); err != nil {
			return err
		}
		var missing []uint32
		for n := r.pub.Manifest().Head / sliceSpan; n < r.current().sliceCount(); n++ {
			missing = append(missing, n)
		}
		if len(missing) == 0 {
			return nil
		}
		if err := r.addABICache(); err != nil {
			return err
		}
		if err := r.append(ctx, missing, ready); err != nil {
			return err
		}
		ready = nil
		if err := r.reload(ctx); err != nil {
			return err
		}
	}
}

// stageUnfinished downloads the finished copy of the slice the store is in the middle of and checks that it holds the store's head.
func (r *restorer) stageUnfinished(ctx context.Context, p *plan) (*staged, error) {
	s, err := r.stage(ctx, p.keep)
	if err != nil {
		return nil, err
	}
	if err := r.step(stepStaged, p.keep); err != nil {
		return nil, err
	}
	b, err := appendlog.BoundsAt(r.staging, sliceSpan, p.head)
	if err != nil {
		return nil, err
	}
	id, err := blockID(b.HeadData)
	if err != nil {
		return nil, err
	}
	if have := r.pub.Manifest().HeadID; id != have {
		return nil, fmt.Errorf("block %d is %x in %s and %x at the source; they hold different histories and nothing was changed", p.head, have, r.o.CoreRoot, id)
	}
	return s, nil
}

// removeAbove ends the store after its first keep slices.
func (r *restorer) removeAbove(keep uint32) error {
	var err error
	if keep == 0 {
		_, err = r.pub.ResetAll(nil)
	} else {
		_, err = r.pub.ResetAfter(keep*sliceSpan, nil)
	}
	if err != nil {
		return err
	}
	return r.step(stepReset, keep)
}

func (r *restorer) step(s restoreStep, num uint32) error {
	if err := r.o.hook(s, num); err != nil {
		return &hookError{err}
	}
	return nil
}

func (r *restorer) stagedABIs() string { return filepath.Join(r.staging, "abis") }

// stageABICache downloads the current catalog's ABI cache unless it is already here.
func (r *restorer) stageABICache(ctx context.Context) error {
	for try := 0; ; try++ {
		c := r.current().ABICache
		if r.abiFor == c.LastBlock {
			return nil
		}
		err := r.fetchFile(ctx, c.URL, 0, c.Bytes, c.SHA256, func(body io.Reader) error {
			_, err := unpack(body, r.stagedABIs(), []string{"abis.dat", "abis.index"}, r.o.wrapFile)
			return err
		})
		if errors.Is(err, errGone) && try < 3 {
			if err := r.reload(ctx); err != nil {
				return err
			}
			if r.current().ABICache.URL != c.URL {
				continue
			}
		}
		if err != nil {
			return fmt.Errorf("ABI cache: %w", err)
		}
		r.abiFor = c.LastBlock
		return nil
	}
}

// addABICache appends the downloaded entries above the committed head. Each commit then names only what its head needs.
func (r *restorer) addABICache() error {
	m := r.pub.Manifest()
	if _, err := abicache.TruncateTo(r.o.ABIRoot, m.ABIDataEnd, m.ABIIndexLen); err != nil {
		return err
	}
	if err := abicache.Extend(r.o.ABIRoot, r.stagedABIs(), m.Head); err != nil {
		return fmt.Errorf("ABI cache: %w", err)
	}
	return r.step(stepABICache, 0)
}

type staged struct {
	num uint32
	dir string
	fin *appendlog.FinishedSlice
}

// append downloads slices side by side, puts them in place in order and commits as it goes, so an interruption loses only the last few.
func (r *restorer) append(ctx context.Context, nums []uint32, ready *staged) error {
	started := time.Now()
	var bytes, total int64
	for _, n := range nums {
		_, s := r.current().find(n)
		total += s.Bytes
	}
	batch := &placedSlices{r: r, last: time.Now()}
	logged := started
	err := r.stageAll(ctx, nums, ready, func(s *staged) error {
		if err := os.RemoveAll(r.sliceDir(s.num)); err != nil {
			return err
		}
		if err := os.Rename(s.dir, r.sliceDir(s.num)); err != nil {
			return err
		}
		batch.slices = append(batch.slices, s)
		_, entry := r.current().find(s.num)
		bytes += entry.Bytes
		r.res.Downloaded++
		if err := r.step(stepPlaced, s.num); err != nil {
			return err
		}
		if time.Since(batch.last) < commitInterval {
			return nil
		}
		if time.Since(logged) >= 30*time.Second {
			logged = time.Now()
			rate := float64(bytes) / time.Since(started).Seconds()
			r.o.Log("Restored through block %d, %s of %s at %.0f MB/s", s.fin.Bounds.Head, gigabytes(bytes), gigabytes(total), rate/1e6)
		}
		return batch.commit()
	})
	var killed *hookError
	if errors.As(err, &killed) {
		return err
	}
	if err != nil {
		os.RemoveAll(r.staging) // frees space, so that the commit fits on a full disk
	}
	return errors.Join(err, batch.commit())
}

// hookError is a test's stand-in for a killed process, after which nothing may run.
type hookError struct{ error }

func (e *hookError) Unwrap() error { return e.error }

// placedSlices is the store and ABI cache as Publisher.Commit sees them.
type placedSlices struct {
	r      *restorer
	slices []*staged
	last   time.Time
}

func (b *placedSlices) commit() error {
	b.last = time.Now()
	if len(b.slices) == 0 {
		return nil
	}
	if _, err := b.r.pub.Commit(b, placedABIs{b}); err != nil {
		return err
	}
	num := b.slices[len(b.slices)-1].num
	b.slices = nil
	return b.r.step(stepCommitted, num)
}

func (b *placedSlices) MarkPublished(uint32) {}

func (b *placedSlices) SyncForCommit() (appendlog.CommitState, error) {
	infos := make([]appendlog.SliceInfo, len(b.slices))
	for i, s := range b.slices {
		infos[i] = s.fin.Info
	}
	if err := coremanifest.SyncDir(b.r.o.CoreRoot); err != nil {
		return appendlog.CommitState{}, err
	}
	if err := appendlog.PutSliceInfos(b.r.o.CoreRoot, sliceSpan, infos); err != nil {
		return appendlog.CommitState{}, err
	}
	last := b.slices[len(b.slices)-1].fin
	return appendlog.CommitState{CoreBounds: last.Bounds, HeadData: last.LastData}, nil
}

type placedABIs struct{ b *placedSlices }

func (a placedABIs) SyncBounds() (uint64, uint32, error) {
	return abicache.CommittedBounds(a.b.r.o.ABIRoot, a.b.slices[len(a.b.slices)-1].fin.Bounds.Head)
}

// stageAll downloads slices with several connections and hands them to use in order.
func (r *restorer) stageAll(ctx context.Context, nums []uint32, ready *staged, use func(*staged) error) error {
	ctx, cancel := context.WithCancel(ctx)
	type result struct {
		s   *staged
		err error
	}
	type job struct {
		num  uint32
		done chan result
	}
	jobs := make(chan job)
	ordered := make(chan chan result, 4*r.o.Downloads)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	for range min(r.o.Downloads, len(nums)) {
		wg.Go(func() {
			for j := range jobs {
				if ready != nil && ready.num == j.num {
					j.done <- result{s: ready}
					continue
				}
				s, err := r.stage(ctx, j.num)
				j.done <- result{s, err}
			}
		})
	}
	wg.Go(func() {
		defer close(ordered)
		defer close(jobs)
		for _, n := range nums {
			j := job{n, make(chan result, 1)}
			select {
			case ordered <- j.done:
			case <-ctx.Done():
				return
			}
			select {
			case jobs <- j:
			case <-ctx.Done():
				j.done <- result{err: ctx.Err()}
				return
			}
		}
	})
	used := 0
	for done := range ordered {
		res := <-done
		if res.err != nil {
			return res.err
		}
		if err := use(res.s); err != nil {
			return err
		}
		used++
	}
	if used < len(nums) {
		return ctx.Err()
	}
	return nil
}

// stage downloads one slice into the staging folder and checks it against the catalog and its own files.
func (r *restorer) stage(ctx context.Context, num uint32) (*staged, error) {
	dir := filepath.Join(r.staging, appendlog.SliceDirName(sliceSpan, num))
	for try := 0; ; try++ {
		f, s := r.current().find(num)
		if f == nil {
			return nil, fmt.Errorf("the source no longer lists slice %d", num)
		}
		var sums map[string]string
		err := r.fetchFile(ctx, f.URL, s.Offset, s.Bytes, s.SHA256, func(body io.Reader) (err error) {
			sums, err = unpack(body, dir, sliceFiles, r.o.wrapFile)
			return err
		})
		if errors.Is(err, errGone) && try < 3 {
			if err := r.reload(ctx); err != nil {
				return nil, err
			}
			if now, _ := r.current().find(num); now != nil && now.URL != f.URL {
				continue
			}
		}
		if err != nil {
			return nil, fmt.Errorf("slice %d: %w", num, err)
		}
		fin, err := r.checkStaged(dir, num, s, sums["data.log"])
		if err != nil {
			return nil, fmt.Errorf("slice %d in %s: %w; the publisher has to upload the file again", num, path.Base(f.URL), err)
		}
		return &staged{num: num, dir: dir, fin: fin}, nil
	}
}

func (r *restorer) checkStaged(dir string, num uint32, s *Slice, sum string) (*appendlog.FinishedSlice, error) {
	text, err := os.ReadFile(filepath.Join(dir, "sha256.txt"))
	if err != nil {
		return nil, err
	}
	if len(text) < 64 || string(text[:64]) != sum {
		return nil, errors.New("data.log does not match its sha256.txt")
	}
	fin, err := appendlog.ReadFinishedSlice(dir, sliceSpan, num)
	if err != nil {
		return nil, err
	}
	id, err := blockID(fin.LastData)
	if err != nil {
		return nil, err
	}
	if hex.EncodeToString(id[:]) != s.LastBlockID {
		return nil, fmt.Errorf("its last block is %x and the catalog says %s", id, s.LastBlockID)
	}
	return fin, nil
}

// fetchFile reads one checksummed range through use, and once more when the bytes that arrived were wrong.
func (r *restorer) fetchFile(ctx context.Context, ref string, offset, length int64, sum string, use func(io.Reader) error) error {
	address, err := r.src.resolve(r.o.Chain, ref)
	if err != nil {
		return err
	}
	var last error
	for range 2 {
		body := r.src.read(ctx, address, offset, length)
		count := newHashCounter()
		tee := io.TeeReader(body, count)
		err := use(tee)
		var disk *diskError
		if errors.As(err, &disk) || errors.Is(err, errGone) || ctx.Err() != nil {
			body.Close()
			return err
		}
		_, rest := io.Copy(io.Discard, tee)
		body.Close()
		if rest != nil {
			return rest
		}
		if got := count.sum(); got != sum {
			last = fmt.Errorf("%s arrived damaged: bytes %d to %d have checksum %s and the catalog says %s", address, offset, offset+length-1, got, sum)
			continue
		}
		return err
	}
	return fmt.Errorf("%w; the publisher has to upload it again", last)
}

func (r *restorer) current() *Catalog {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.catalog
}

func (r *restorer) reload(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, err := r.src.catalog(ctx, r.o.Chain)
	if err != nil {
		return err
	}
	if c.ChainID != r.catalog.ChainID {
		return fmt.Errorf("the source's catalog changed from chain %s to %s", r.catalog.ChainID, c.ChainID)
	}
	if c.LastBlock < r.catalog.LastBlock {
		return fmt.Errorf("the source's catalog went back from block %d to %d", r.catalog.LastBlock, c.LastBlock)
	}
	r.catalog = c
	return nil
}

func (r *restorer) replaceNamed(ctx context.Context, p *plan) error {
	r.res.KeptThrough = p.head
	if r.pub.Adopting() {
		if err := r.pub.Prepare(); err != nil {
			return err
		}
	}
	last := p.keep - 1
	if p.head != p.keep*sliceSpan || p.swap[len(p.swap)-1] != last {
		return r.swap(ctx, p.swap)
	}
	// The manifest records the length of the slice that holds the head, so that slice is removed and appended again.
	s, err := r.stage(ctx, last)
	if err != nil {
		return err
	}
	if err := r.step(stepStaged, last); err != nil {
		return err
	}
	if err := r.stageABICache(ctx); err != nil {
		return err
	}
	if err := r.removeAbove(last); err != nil {
		return err
	}
	if err := r.addABICache(); err != nil {
		return err
	}
	if err := r.append(ctx, []uint32{last}, s); err != nil {
		return err
	}
	m := r.pub.Manifest()
	if _, err := abicache.TruncateTo(r.o.ABIRoot, m.ABIDataEnd, m.ABIIndexLen); err != nil {
		return err
	}
	return r.swap(ctx, p.swap[:len(p.swap)-1])
}

// swap puts a downloaded copy in the place of a slice below the head, or of one that is missing.
func (r *restorer) swap(ctx context.Context, nums []uint32) error {
	if len(nums) == 0 {
		return nil
	}
	if err := r.pub.BumpEpoch(); err != nil {
		return err
	}
	return r.stageAll(ctx, nums, nil, func(s *staged) error {
		live, old := r.sliceDir(s.num), filepath.Join(r.staging, fmt.Sprintf("old-%d", s.num))
		err := os.Rename(live, old)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := r.step(stepOldMoved, s.num); err != nil {
			return err
		}
		if err := os.Rename(s.dir, live); err != nil {
			return err
		}
		if err := coremanifest.SyncDir(r.o.CoreRoot); err != nil {
			return err
		}
		if err := appendlog.PutSliceInfos(r.o.CoreRoot, sliceSpan, []appendlog.SliceInfo{s.fin.Info}); err != nil {
			return err
		}
		r.res.Downloaded++
		r.o.Log("Replaced slice %d, blocks %d to %d", s.num, s.fin.Info.StartBlock, s.fin.Info.EndBlock)
		if err := r.step(stepReplaced, s.num); err != nil {
			return err
		}
		return os.RemoveAll(old)
	})
}

// fetchSnapshot takes the catalog's newest snapshot, or checks the operator's own file.
func (r *restorer) fetchSnapshot(ctx context.Context) error {
	if r.o.Snapshot != "" {
		info, err := readSnapshotFile(r.o.Snapshot)
		if err != nil {
			return err
		}
		r.res.SnapshotPath, r.res.Snapshot = r.o.Snapshot, info
		return r.checkSnapshot(info)
	}
	if err := r.reload(ctx); err != nil {
		return err
	}
	s := r.current().Snapshot
	if s == nil || s.Block > r.res.Head {
		r.o.Log("The source names no nodeos snapshot at or below block %d; start nodeos from one of your own", r.res.Head)
		return nil
	}
	if err := coremanifest.MkdirAllDurable(r.o.SnapshotDir); err != nil {
		return err
	}
	to := filepath.Join(r.o.SnapshotDir, fmt.Sprintf("snapshot-%s-%010d-%s.bin", r.o.Chain, s.Block, s.SHA256[:8]))
	info, err := readSnapshotFile(to)
	if err != nil {
		r.o.Log("Downloading the nodeos snapshot at block %d, %s", s.Block, gigabytes(s.Bytes))
		part := to + partialSuffix
		defer os.Remove(part)
		err = r.fetchFile(ctx, s.URL, 0, s.Bytes, s.SHA256, func(body io.Reader) error {
			plain, done, err := plainSnapshot(body)
			if err != nil {
				return err
			}
			defer done()
			_, err = unpackFile(plain, part, r.o.wrapFile)
			return err
		})
		if err != nil {
			return fmt.Errorf("nodeos snapshot: %w", err)
		}
		if info, err = readSnapshotFile(part); err != nil {
			return err
		}
		if err := os.Rename(part, to); err != nil {
			return err
		}
		if err := coremanifest.SyncDir(r.o.SnapshotDir); err != nil {
			return err
		}
	}
	r.res.SnapshotPath, r.res.Snapshot = to, info
	return r.checkSnapshot(info)
}

func readSnapshotFile(path string) (*SnapshotInfo, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := ReadSnapshotInfo(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return info, nil
}

func (r *restorer) checkSnapshot(s *SnapshotInfo) error {
	name := r.res.SnapshotPath
	b := r.pub.Binding()
	if s.ChainID != b.ChainID {
		return fmt.Errorf("%s is of chain %x and the store holds chain %x", name, s.ChainID, b.ChainID)
	}
	if s.Block > r.res.Head {
		return fmt.Errorf("%s is at block %d, above the store's last block %d, and nodeos would leave a gap; use a snapshot at or below block %d", name, s.Block, r.res.Head, r.res.Head)
	}
	at, err := appendlog.BoundsAt(r.o.CoreRoot, sliceSpan, s.Block)
	if err != nil {
		return err
	}
	id, err := blockID(at.HeadData)
	if err != nil {
		return err
	}
	if id != s.BlockID {
		return fmt.Errorf("%s is at block %d with ID %x and the store holds %x", name, s.Block, s.BlockID, id)
	}
	return nil
}

// preflight runs the checks of coreindex --preflight on the finished store.
func (r *restorer) preflight() error {
	o := preflight.Options{Target: preflight.TargetDirect, CoreRoot: r.o.CoreRoot, ABIRoot: r.o.ABIRoot, ChainID: r.pub.Binding().ChainID, HeadID: blockID}
	if s := r.res.Snapshot; s != nil {
		o.Snapshot = &preflight.SnapshotInfo{Version: s.Version, ChainID: hex.EncodeToString(s.ChainID[:]), HeadBlockID: hex.EncodeToString(s.BlockID[:]), HeadBlockNum: s.Block}
	}
	report := preflight.Run(o)
	if report.Result != preflight.ResultReady {
		return fmt.Errorf("the restored store does not pass its checks: %v", append(report.Blockers, report.Unestablished...))
	}
	return nil
}

// explain adds what to do next to an error that stopped the work.
func (r *restorer) explain(err error) error {
	if r.pub.Adopting() {
		return err
	}
	m := r.pub.Manifest()
	if m.Head == 0 {
		return fmt.Errorf("%w\nThe store holds no blocks yet. Run the same command again to continue", err)
	}
	return fmt.Errorf("%w\nThe store is valid through block %d. Run the same command again to continue", err, m.Head)
}
