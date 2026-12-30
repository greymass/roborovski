package coresource

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/coremanifest"
	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
	"github.com/klauspost/compress/zstd"
)

const (
	keepReplacedFiles  = 30 * 24 * time.Hour
	keepReplacedCaches = 24 * time.Hour
	checkpointInterval = 15 * time.Minute
	snapshotInterval   = 24 * time.Hour
	snapshotAttempts   = 4
)

type PublishOptions struct {
	Chain         string
	CoreRoot      string
	ABIRoot       string
	CatalogTarget string // a folder, or a file of S3 settings
	FilesTarget   string // the same, for everything but the catalog; empty uses CatalogTarget
	FilesURL      string // address FilesTarget is served from, when its settings do not say
	SnapshotURL   string // address that redirects to the newest nodeos snapshot
	UploadAgain   []string
	Uploads       int
	UploadLimit   int64 // bytes per second for the run, 0 for none
	Agent         string
	Log           func(format string, args ...any)

	archiveSlices uint32
	partSize      int
	retryWait     time.Duration
	now           func() time.Time
}

type publisher struct {
	o       PublishOptions
	catalog *Catalog
	seen    time.Time // Updated of the catalog this run last read or wrote
	catT    target
	fileT   target
	fileURL string // prefix of file URLs in the catalog, empty when they are relative to it
	pack    *packer
	head    uint32 // last block of the store's newest finished slice
	saved   time.Time
	dirty   bool
}

// Publish uploads what the source lacks from a store that may have a running writer, then its catalog.
func Publish(ctx context.Context, o PublishOptions) error {
	if err := o.defaults(); err != nil {
		return err
	}
	unlock, err := lockPublish(o)
	if err != nil {
		return err
	}
	defer unlock()
	p := &publisher{o: o}
	if p.pack, err = newPacker(); err != nil {
		return err
	}
	if err := p.openTargets(); err != nil {
		return err
	}
	if err := p.load(ctx); err != nil {
		return err
	}
	if err := p.fileT.abandon(ctx, o.Chain); err != nil {
		return fmt.Errorf("remove unfinished uploads: %w", err)
	}
	for _, name := range o.UploadAgain {
		if err := p.uploadAgain(ctx, name); err != nil {
			return err
		}
	}
	if err := p.uploadMissing(ctx); err != nil {
		// A stopped run still lists what it uploaded.
		last, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
		defer cancel()
		return errors.Join(err, p.save(last))
	}
	snapErr := p.updateSnapshot(ctx)
	if snapErr != nil {
		snapErr = fmt.Errorf("nodeos snapshot: %w", snapErr)
	}
	if err := errors.Join(snapErr, p.removeReplaced(ctx), p.save(ctx)); err != nil {
		return err
	}
	o.Log("%s is published through block %d", o.Chain, p.catalog.LastBlock)
	return nil
}

func (o *PublishOptions) defaults() error {
	if err := checkChainName(o.Chain); err != nil {
		return err
	}
	if o.CoreRoot == "" || o.CatalogTarget == "" {
		return errors.New("publishing needs the store's path and a place for the catalog")
	}
	if o.ABIRoot == "" {
		o.ABIRoot = filepath.Join(o.CoreRoot, "abis")
	}
	if o.Uploads <= 0 {
		o.Uploads = 8
	}
	if o.Log == nil {
		o.Log = func(string, ...any) {}
	}
	if o.archiveSlices == 0 {
		o.archiveSlices = slicesInArchive
	}
	if o.partSize == 0 {
		o.partSize = s3PartSize
	}
	if o.retryWait == 0 {
		o.retryWait = time.Second
	}
	if o.now == nil {
		o.now = time.Now
	}
	return nil
}

// lockPublish keeps two runs of the same publish on this machine apart.
func lockPublish(o PublishOptions) (func(), error) {
	dir, err := os.UserCacheDir()
	if err == nil {
		err = os.MkdirAll(filepath.Join(dir, "roboutil"), 0755)
	}
	if err != nil {
		dir = os.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "roboutil"), 0755); err != nil {
			return nil, err
		}
	}
	where, err := filepath.Abs(o.CatalogTarget)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256([]byte(where))
	path := filepath.Join(dir, "roboutil", fmt.Sprintf("publish-%s-%x.lock", o.Chain, sum[:6]))
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, fmt.Errorf("another publish of %s to %s is running (%s is locked)", o.Chain, o.CatalogTarget, path)
	}
	return func() { f.Close() }, nil
}

func (p *publisher) openTargets() (err error) {
	limit := newLimiter(p.o.UploadLimit)
	if p.catT, err = openTarget(p.o.CatalogTarget, p.o, limit); err != nil {
		return fmt.Errorf("catalog target: %w", err)
	}
	if p.o.FilesTarget == "" || p.o.FilesTarget == p.o.CatalogTarget {
		p.fileT = p.catT
		return nil
	}
	if p.fileT, err = openTarget(p.o.FilesTarget, p.o, limit); err != nil {
		return fmt.Errorf("files target: %w", err)
	}
	if p.fileURL = p.o.FilesURL; p.fileURL == "" {
		p.fileURL = p.fileT.publicURL()
	}
	if !isWeb(p.fileURL) {
		return fmt.Errorf("the catalog has to name the web address that serves %s", p.fileT)
	}
	p.fileURL = strings.TrimRight(p.fileURL, "/") + "/" + p.o.Chain + "/"
	return nil
}

func (p *publisher) load(ctx context.Context) error {
	data, err := p.catT.get(ctx, p.o.Chain+"/"+CatalogName)
	switch {
	case errors.Is(err, errNotFound):
		p.catalog = &Catalog{Format: CatalogFormat, Chain: p.o.Chain, SliceBlocks: sliceSpan}
	case err != nil:
		return fmt.Errorf("read the published catalog: %w", err)
	default:
		if p.catalog, err = ParseCatalog(data); err != nil {
			return fmt.Errorf("published catalog: %w", err)
		}
	}
	p.seen = p.catalog.Updated

	binding, err := coremanifest.ReadBinding(p.o.CoreRoot)
	if errors.Is(err, coremanifest.ErrNoBinding) {
		return fmt.Errorf("%s is no core storage that a writer of release v1.0.0 or later has opened", p.o.CoreRoot)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", p.o.CoreRoot, err)
	}
	if !binding.ChainKnown() {
		return fmt.Errorf("%s does not record its chain ID; start its writer with a chain ID once", p.o.CoreRoot)
	}
	chain := hex.EncodeToString(binding.ChainID[:])
	if p.catalog.ChainID == "" {
		p.catalog.ChainID = chain
	} else if p.catalog.ChainID != chain {
		return fmt.Errorf("%s holds chain %s and the published catalog is of chain %s", p.o.CoreRoot, chain, p.catalog.ChainID)
	}
	m, err := coremanifest.ReadPublished(p.o.CoreRoot)
	if err != nil {
		return fmt.Errorf("%s: %w", p.o.CoreRoot, err)
	}
	if m.ABIFloor > 0 {
		return fmt.Errorf("the ABI cache of %s starts at block %d; only a store with the chain's full history can be published", p.o.CoreRoot, m.ABIFloor)
	}
	nums, err := appendlog.SliceNumbers(p.o.CoreRoot, sliceSpan)
	if err != nil {
		return err
	}
	for i, n := range nums {
		if n != uint32(i) {
			return fmt.Errorf("%s has no slice %d; only a store with the chain's full history can be published", p.o.CoreRoot, i)
		}
	}
	finished := min(uint32(len(nums)), m.Head/sliceSpan)
	if finished > 0 && !p.settled(finished-1) {
		finished--
	}
	p.head = finished * sliceSpan
	return p.checkContinues()
}

// settled reports whether the writer is done with a slice's files; coreindex marks and hashes a full slice a moment after committing it.
func (p *publisher) settled(num uint32) bool {
	h, err := appendlog.ReadDataLogHeader(filepath.Join(p.sliceDir(num), "data.log"))
	if err != nil || h.Finalized != 1 {
		return false
	}
	st, err := os.Stat(filepath.Join(p.sliceDir(num), "sha256.txt"))
	return err == nil && st.Size() >= 64
}

func (p *publisher) sliceDir(num uint32) string {
	return filepath.Join(p.o.CoreRoot, appendlog.SliceDirName(sliceSpan, num))
}

// checkContinues refuses a store that follows another branch than the published files.
func (p *publisher) checkContinues() error {
	shared := min(p.catalog.LastBlock, p.head) / sliceSpan
	if shared == 0 {
		return nil
	}
	fin, err := appendlog.ReadFinishedSlice(p.sliceDir(shared-1), sliceSpan, shared-1)
	if err != nil {
		return err
	}
	id, err := blockID(fin.LastData)
	if err != nil {
		return err
	}
	if _, s := p.catalog.find(shared - 1); s.LastBlockID != hex.EncodeToString(id[:]) {
		return fmt.Errorf("block %d is %x in %s and %s in the published files; they are from different histories", fin.Bounds.Head, id, p.o.CoreRoot, s.LastBlockID)
	}
	return nil
}

func blockID(data []byte) (id [32]byte, err error) {
	if len(data) < 40 {
		return id, fmt.Errorf("block record is %d bytes, too short for a block ID", len(data))
	}
	copy(id[:], data[8:40])
	return id, nil
}

func (p *publisher) uploadMissing(ctx context.Context) error {
	finished := p.head / sliceSpan
	for first := uint32(0); first < finished; first += p.o.archiveSlices {
		count := min(p.o.archiveSlices, finished-first)
		if count == p.o.archiveSlices {
			if f, _ := p.catalog.find(first); f != nil && uint32(len(f.Slices)) == count {
				continue
			}
			if err := p.uploadFile(ctx, first, count, rangeName(first*sliceSpan+1, (first+count)*sliceSpan)+fileSuffix); err != nil {
				return err
			}
			continue
		}
		for num := max(first, p.catalog.sliceCount()); num < finished; num++ {
			if err := p.uploadFile(ctx, num, 1, rangeName(num*sliceSpan+1, (num+1)*sliceSpan)+fileSuffix); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *publisher) uploadAgain(ctx context.Context, name string) error {
	for _, f := range p.catalog.Files {
		if path.Base(f.URL) != name {
			continue
		}
		if f.LastBlock > p.head {
			return fmt.Errorf("%s: %s ends at block %d", name, p.o.CoreRoot, p.head)
		}
		err := p.uploadFile(ctx, (f.FirstBlock-1)/sliceSpan, uint32(len(f.Slices)), nextName(f.URL, f.FirstBlock, f.LastBlock))
		return errors.Join(err, p.save(ctx))
	}
	return fmt.Errorf("the catalog lists no file named %q", name)
}

// uploadFile packs count slices from first into one file and lists it in place of what the catalog had for those blocks.
func (p *publisher) uploadFile(ctx context.Context, first, count uint32, name string) error {
	folder := "slices/"
	if count > 1 {
		folder = "archives/"
	}
	f := File{URL: p.fileURL + folder + name, FirstBlock: first*sliceSpan + 1, LastBlock: (first + count) * sliceSpan}
	started := p.o.now()
	u, err := p.fileT.create(ctx, p.o.Chain+"/"+folder+name, putOptions{contentType: "application/zstd"})
	if err != nil {
		return err
	}
	whole := newHashCounter()
	w := io.MultiWriter(u, whole)
	for num := first; num < first+count; num++ {
		s, err := p.packSlice(w, num)
		if err != nil {
			u.abort()
			return err
		}
		s.Offset = whole.n - s.Bytes
		f.Slices = append(f.Slices, *s)
	}
	if err := p.pack.end(w); err != nil {
		u.abort()
		return err
	}
	if err := u.commit(); err != nil {
		return fmt.Errorf("upload %s: %w", name, err)
	}
	f.Bytes, f.SHA256 = whole.n, whole.sum()
	p.list(f)
	p.o.Log("Uploaded %s%s, %s in %s", folder, name, gigabytes(f.Bytes), p.o.now().Sub(started).Round(time.Second))
	if p.saved.IsZero() {
		p.saved = started
	}
	if p.o.now().Sub(p.saved) >= checkpointInterval {
		return p.save(ctx)
	}
	return nil
}

func (p *publisher) list(f File) {
	files := make([]File, 0, len(p.catalog.Files)+1)
	placed := false
	for _, old := range p.catalog.Files {
		if old.FirstBlock >= f.FirstBlock && old.LastBlock <= f.LastBlock {
			p.replaced(old.URL, keepReplacedFiles)
			continue
		}
		if !placed && old.FirstBlock > f.LastBlock {
			files, placed = append(files, f), true
		}
		files = append(files, old)
	}
	if !placed {
		files = append(files, f)
	}
	p.catalog.Files = files
	p.catalog.LastBlock = files[len(files)-1].LastBlock
	p.dirty = true
}

func (p *publisher) replaced(url string, keep time.Duration) {
	p.catalog.Publisher.Remove = append(p.catalog.Publisher.Remove, Removal{URL: url, After: p.o.now().Add(keep).UTC().Truncate(time.Second)})
}

// packSlice writes one slice as a frame and checks data.log against its sha256.txt as it is read.
func (p *publisher) packSlice(w io.Writer, num uint32) (*Slice, error) {
	dir := p.sliceDir(num)
	fin, err := appendlog.ReadFinishedSlice(dir, sliceSpan, num)
	if err != nil {
		return nil, err
	}
	id, err := blockID(fin.LastData)
	if err != nil {
		return nil, err
	}
	dataPath := filepath.Join(dir, "data.log")
	want := ""
	text, err := os.ReadFile(filepath.Join(dir, "sha256.txt"))
	switch {
	case errors.Is(err, os.ErrNotExist):
		p.o.Log("%s has no sha256.txt; checking its records instead", dir)
		if err := appendlog.CheckSliceRecords(dir); err != nil {
			return nil, fmt.Errorf("%s: %w", dir, err)
		}
		if want, err = appendlog.ComputeFileHash(dataPath); err != nil {
			return nil, err
		}
		text = []byte(want + "\n")
	case err != nil:
		return nil, err
	default:
		want = strings.TrimSpace(string(text))
	}

	dataSize, indexSize := int64(fin.Bounds.SliceDataEnd), 4+int64(fin.Bounds.SliceIndexLen)*32
	data := fileEntry("", dataPath, dataSize)
	read := newHashCounter()
	inner := data.open
	data.open = func() (io.Reader, func(), error) {
		r, done, err := inner()
		if err != nil {
			return nil, nil, err
		}
		return io.TeeReader(r, read), done, nil
	}
	entries := []packEntry{data, fileEntry("", filepath.Join(dir, "blocks.index"), indexSize), bytesEntry("", string(text))}
	for i := range entries {
		entries[i].name = filepath.Base(dir) + "/" + sliceFiles[i]
	}
	n, sum, err := p.pack.frame(w, entries)
	if err != nil {
		return nil, err
	}
	if got := read.sum(); got != want {
		return nil, fmt.Errorf("slice %d is damaged in this store: %s has checksum %s and its sha256.txt says %s; nothing of it was published", num, dataPath, got, want)
	}
	return &Slice{Bytes: n, Size: dataSize + indexSize + int64(len(text)), SHA256: sum, LastBlockID: hex.EncodeToString(id[:])}, nil
}

// save uploads an ABI cache that ends with the last listed slice and then the catalog.
func (p *publisher) save(ctx context.Context) error {
	if !p.dirty || p.catalog.LastBlock == 0 {
		return nil
	}
	if c := p.catalog.ABICache; c == nil || c.LastBlock != p.catalog.LastBlock {
		if err := p.uploadABICache(ctx); err != nil {
			return fmt.Errorf("ABI cache: %w", err)
		}
	}
	key := p.o.Chain + "/" + CatalogName
	published := time.Time{}
	switch data, err := p.catT.get(ctx, key); {
	case err == nil:
		c, err := ParseCatalog(data)
		if err != nil {
			return fmt.Errorf("published catalog: %w", err)
		}
		published = c.Updated
	case !errors.Is(err, errNotFound):
		return fmt.Errorf("read the published catalog: %w", err)
	}
	if !published.Equal(p.seen) {
		return errors.New("another server changed the published catalog during this run; only one server can publish a chain")
	}
	next := *p.catalog
	next.Updated = p.o.now().UTC().Truncate(time.Microsecond)
	if !next.Updated.After(p.seen) {
		next.Updated = p.seen.Add(time.Microsecond)
	}
	if err := next.check(); err != nil {
		return err
	}
	data, err := json.Marshal(&next)
	if err != nil {
		return err
	}
	if err := putBytes(ctx, p.catT, key, data, putOptions{contentType: "application/json", cacheControl: "no-cache"}); err != nil {
		return fmt.Errorf("upload the catalog: %w", err)
	}
	p.catalog.Updated, p.seen, p.saved, p.dirty = next.Updated, next.Updated, p.o.now(), false
	return nil
}

func (p *publisher) uploadABICache(ctx context.Context) error {
	last := p.catalog.LastBlock
	dataEnd, entries, err := abicache.CommittedBounds(p.o.ABIRoot, last)
	if err != nil {
		return err
	}
	name := fmt.Sprintf("abis/%010d%s", last, fileSuffix)
	u, err := p.fileT.create(ctx, p.o.Chain+"/"+name, putOptions{contentType: "application/zstd"})
	if err != nil {
		return err
	}
	whole := newHashCounter()
	w := io.MultiWriter(u, whole)
	indexSize := int64(entries) * abicache.IndexEntrySize
	files := []packEntry{fileEntry("abis.dat", filepath.Join(p.o.ABIRoot, "abis.dat"), int64(dataEnd)), fileEntry("abis.index", filepath.Join(p.o.ABIRoot, "abis.index"), indexSize)}
	if _, _, err = p.pack.frame(w, files); err == nil {
		err = p.pack.end(w)
	}
	if err != nil {
		u.abort()
		return err
	}
	if err := u.commit(); err != nil {
		return err
	}
	if old := p.catalog.ABICache; old != nil {
		p.replaced(old.URL, keepReplacedCaches)
	}
	p.catalog.ABICache = &ABICache{URL: p.fileURL + name, LastBlock: last, Bytes: whole.n, Size: int64(dataEnd) + indexSize, SHA256: whole.sum()}
	return nil
}

// removeReplaced deletes replaced files whose time is up, then drops them from the list the next catalog carries.
func (p *publisher) removeReplaced(ctx context.Context) error {
	var kept []Removal
	var failed error
	for _, r := range p.catalog.Publisher.Remove {
		if failed != nil || p.o.now().Before(r.After) {
			kept = append(kept, r)
			continue
		}
		key, ours := strings.CutPrefix(r.URL, p.fileURL)
		if !ours || isWeb(key) || !filepath.IsLocal(key) {
			p.o.Log("%s was replaced and is on another host; remove it there", r.URL)
			p.dirty = true
			continue
		}
		if err := p.fileT.remove(ctx, p.o.Chain+"/"+key); err != nil {
			failed = fmt.Errorf("remove %s: %w", r.URL, err)
			kept = append(kept, r)
			continue
		}
		p.o.Log("Removed %s, replaced earlier", r.URL)
		p.dirty = true
	}
	p.catalog.Publisher.Remove = kept
	return failed
}

// updateSnapshot looks for a newer nodeos snapshot once a day and names it once the published blocks reach it.
func (p *publisher) updateSnapshot(ctx context.Context) error {
	if p.catalog.LastBlock == 0 {
		return nil
	}
	state := &p.catalog.Publisher
	if p.o.SnapshotURL != "" && p.o.now().Sub(state.SnapshotChecked) >= snapshotInterval {
		var s *Snapshot
		var err error
		for attempt := range snapshotAttempts {
			if s, err = p.newestSnapshot(ctx); err == nil || permanent(err) {
				break
			}
			if serr := sleep(ctx, p.o.retryWait<<(2*attempt)); serr != nil {
				return serr
			}
		}
		if err != nil {
			return err
		}
		if s != nil {
			state.SnapshotWaiting = s
		}
		state.SnapshotChecked = p.o.now().UTC().Truncate(time.Second)
		p.dirty = true
	}
	w := state.SnapshotWaiting
	if w == nil || w.Block > min(p.catalog.LastBlock, p.head) {
		return nil
	}
	state.SnapshotWaiting, p.dirty = nil, true
	b, err := appendlog.BoundsAt(p.o.CoreRoot, sliceSpan, w.Block)
	if err != nil {
		return err
	}
	id, err := blockID(b.HeadData)
	if err != nil {
		return err
	}
	if w.BlockID != hex.EncodeToString(id[:]) {
		return fmt.Errorf("%s is at block %d with ID %s, and core storage holds %x; it is not used", w.URL, w.Block, w.BlockID, id)
	}
	p.catalog.Snapshot = w
	p.o.Log("The catalog names the nodeos snapshot at block %d", w.Block)
	return nil
}

func (p *publisher) newestSnapshot(ctx context.Context) (*Snapshot, error) {
	client := newHTTPClient(1)
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.o.SnapshotURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", p.o.Agent)
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	idle := time.AfterFunc(readIdleTimeout, func() { cancel(fmt.Errorf("nothing arrived for %s", readIdleTimeout)) })
	body := &idleReader{body: resp.Body, idle: idle, ctx: ctx, cancel: cancel}
	defer body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s: %s", p.o.SnapshotURL, resp.Status)
	}
	final := resp.Request.URL.String()
	if final == p.o.SnapshotURL {
		return nil, permanentError{fmt.Errorf("%s serves the file itself; the catalog needs an address that redirects to a file name that never changes", final)}
	}
	for _, known := range []*Snapshot{p.catalog.Snapshot, p.catalog.Publisher.SnapshotWaiting} {
		if known != nil && known.URL == final {
			return nil, nil
		}
	}
	p.o.Log("Reading the nodeos snapshot %s", final)
	packed, plain := newHashCounter(), newHashCounter()
	r, done, err := plainSnapshot(io.TeeReader(body, packed))
	if err != nil {
		return nil, err
	}
	defer done()
	info, err := ReadSnapshotInfo(io.TeeReader(r, plain))
	if err == nil {
		_, err = io.Copy(io.Discard, io.TeeReader(r, plain))
	}
	if err == nil {
		_, err = io.Copy(io.Discard, io.TeeReader(body, packed))
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", final, err)
	}
	if got := hex.EncodeToString(info.ChainID[:]); got != p.catalog.ChainID {
		return nil, permanentError{fmt.Errorf("%s is of chain %s, the published chain is %s", final, got, p.catalog.ChainID)}
	}
	return &Snapshot{URL: final, Block: info.Block, BlockID: hex.EncodeToString(info.BlockID[:]), Bytes: packed.n, Size: plain.n, SHA256: packed.sum()}, nil
}

// plainSnapshot decompresses r when it holds zstd data and passes anything else through.
func plainSnapshot(r io.Reader) (io.Reader, func(), error) {
	var magic [4]byte
	n, err := io.ReadFull(r, magic[:])
	if err != nil {
		return nil, nil, fmt.Errorf("snapshot: %w", err)
	}
	r = io.MultiReader(strings.NewReader(string(magic[:n])), r)
	if string(magic[:]) != zstdMagic {
		return r, func() {}, nil
	}
	dec, err := zstd.NewReader(r)
	if err != nil {
		return nil, nil, err
	}
	return dec, dec.Close, nil
}

func gigabytes(n int64) string {
	if n < 1e8 {
		return fmt.Sprintf("%.1f MB", float64(n)/1e6)
	}
	return fmt.Sprintf("%.1f GB", float64(n)/1e9)
}
