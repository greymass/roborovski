package publish

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/coremanifest"
	"github.com/greymass/roborovski/libraries/logger"
	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
)

type CoreStore interface {
	SyncForCommit() (appendlog.CommitState, error)
	MarkPublished(head uint32)
}

type ABIStore interface {
	SyncBounds() (dataEnd uint64, indexLen uint32, err error)
}

type Step int

const (
	StepABISynced Step = iota + 1
	StepCoreSynced
	StepManifestWritten
	StepPublishedWritten
	StepCoreBindingWritten
	StepChainIDCoreWritten
	StepRecoveryPublished
)

type Config struct {
	CoreRoot  string
	ABIRoot   string
	SliceSpan uint32
	ChainID   [32]byte // all zero when unknown
	HeadID    func(block []byte) ([32]byte, error)
	Erase     bool // remove all history under both roots after taking the locks

	VerifyChainOnly bool // refuse a binding of another chain but never record ChainID

	BeforeEpoch func(next uint64) error // runs before a manifest with a new epoch is written
}

// Publisher owns both storage roots for the life of the process and publishes commits through the manifest.
type Publisher struct {
	cfg      Config
	coreLock *coremanifest.WriterLock
	abiLock  *coremanifest.WriterLock
	core     *coremanifest.Binding
	abi      *coremanifest.Binding
	manifest *coremanifest.Manifest
	adopt    bool

	rewriteBindings bool

	FaultHook func(Step) error
}

func Open(cfg Config) (*Publisher, error) {
	if cfg.CoreRoot == "" || cfg.ABIRoot == "" {
		return nil, errors.New("core storage and the ABI cache require nonempty paths")
	}
	var err error
	if cfg.CoreRoot, err = filepath.Abs(cfg.CoreRoot); err != nil {
		return nil, err
	}
	if cfg.ABIRoot, err = filepath.Abs(cfg.ABIRoot); err != nil {
		return nil, err
	}
	if cfg.CoreRoot == cfg.ABIRoot {
		return nil, fmt.Errorf("core storage and the ABI cache need separate directories (both are %s)", cfg.CoreRoot)
	}
	if cfg.SliceSpan == 0 {
		return nil, errors.New("slice span is zero")
	}
	p := &Publisher{cfg: cfg}
	if p.coreLock, err = coremanifest.AcquireWriterLock(cfg.CoreRoot); err != nil {
		return nil, fmt.Errorf("core storage: %w", err)
	}
	if p.abiLock, err = coremanifest.AcquireWriterLock(cfg.ABIRoot); err != nil {
		p.coreLock.Release()
		return nil, fmt.Errorf("ABI cache: %w", err)
	}
	if err := p.load(); err != nil {
		p.Close()
		return nil, err
	}
	return p, nil
}

func (p *Publisher) Close() {
	p.abiLock.Release()
	p.coreLock.Release()
}

// ReleaseLocks drops both locks without any other cleanup, as a killed process would.
func (p *Publisher) ReleaseLocks() { p.Close() }

func (p *Publisher) Manifest() coremanifest.Manifest { return *p.manifest }

func (p *Publisher) Binding() coremanifest.Binding { return *p.core }

// ABIBinding is the binding to stamp into a rebuilt ABI cache.
func (p *Publisher) ABIBinding() coremanifest.Binding { return *p.abi }

func (p *Publisher) Adopting() bool { return p.adopt }

func (p *Publisher) load() error {
	core, err := ReadBinding(p.cfg.CoreRoot, p.cfg.SliceSpan)
	if err != nil {
		return err
	}
	abi, err := ReadBinding(p.cfg.ABIRoot, p.cfg.SliceSpan)
	if err != nil {
		return err
	}
	if err := appendlog.CheckSliceSpan(p.cfg.CoreRoot, p.cfg.SliceSpan); err != nil {
		return err
	}
	if p.cfg.Erase {
		if err := checkChain(core, p.cfg.ChainID); err != nil {
			return err
		}
		if err := checkChain(abi, p.cfg.ChainID); err != nil {
			return err
		}
		if err := eraseRoot(p.cfg.CoreRoot, p.cfg.ABIRoot); err != nil {
			return err
		}
		if err := eraseRoot(p.cfg.ABIRoot, p.cfg.CoreRoot); err != nil {
			return err
		}
		core, abi = nil, nil
	}
	removeStrayTemps(filepath.Join(p.cfg.CoreRoot, coremanifest.ControlDirName), coremanifest.ManifestName, coremanifest.PublishedName)
	removeStrayTemps(p.cfg.ABIRoot, "abis.index")

	m, err := coremanifest.ReadManifest(p.cfg.CoreRoot)
	if err != nil && !errors.Is(err, coremanifest.ErrNoManifest) {
		return err
	}
	core, abi, rewrite, err := coremanifest.ResolvePair(core, abi, m != nil)
	if err != nil {
		return err
	}

	if core != nil {
		if err := checkChain(core, p.cfg.ChainID); err != nil {
			return err
		}
		if p.cfg.ChainID != ([32]byte{}) && !core.ChainKnown() && !p.cfg.VerifyChainOnly {
			core.ChainID, abi.ChainID, rewrite = p.cfg.ChainID, p.cfg.ChainID, true
		}
	} else {
		coreUUID, err := coremanifest.NewUUID()
		if err != nil {
			return err
		}
		abiUUID, err := coremanifest.NewUUID()
		if err != nil {
			return err
		}
		core = &coremanifest.Binding{Role: coremanifest.RoleCore, CoreUUID: coreUUID, ABIUUID: abiUUID, SliceSpan: p.cfg.SliceSpan}
		if !p.cfg.VerifyChainOnly {
			core.ChainID = p.cfg.ChainID
		}
		pair := *core
		pair.Role = coremanifest.RoleABI
		abi = &pair
	}
	if m != nil {
		if err := coremanifest.CheckManifest(core, m); err != nil {
			return err
		}
	}
	p.core, p.abi, p.manifest, p.adopt, p.rewriteBindings = core, abi, m, m == nil, rewrite
	return nil
}

func checkChain(core *coremanifest.Binding, chain [32]byte) error {
	if core != nil && chain != ([32]byte{}) && core.ChainKnown() && core.ChainID != chain {
		return fmt.Errorf("%w: store is bound to chain %x, configured chain is %x", coremanifest.ErrBindingMismatch, core.ChainID, chain)
	}
	return nil
}

func CheckBinding(root string, span uint32, chain [32]byte) error {
	binding, err := ReadBinding(root, span)
	if err != nil {
		return err
	}
	return checkChain(binding, chain)
}

func ReadBinding(root string, span uint32) (*coremanifest.Binding, error) {
	b, err := coremanifest.ReadBinding(root)
	if errors.Is(err, coremanifest.ErrNoBinding) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", coremanifest.BindingPath(root), err)
	}
	if b.SliceSpan != span {
		return nil, fmt.Errorf("%w: %s records %d-block slices, coreindex requires %d", coremanifest.ErrBindingMismatch, coremanifest.BindingPath(root), b.SliceSpan, span)
	}
	return b, nil
}

// Prepare adopts a store that has no manifest, and otherwise publishes the manifest to readers, then truncates both roots to it.
func (p *Publisher) Prepare() error {
	if p.adopt {
		if err := p.adoptStore(); err != nil {
			return err
		}
		return p.publishView()
	}
	return p.recoverStore()
}

func (p *Publisher) publishView() error {
	if err := coremanifest.WritePublished(p.cfg.CoreRoot, p.manifest); err != nil {
		return fmt.Errorf("published view: %w", err)
	}
	return nil
}

func (p *Publisher) recoverStore() error {
	m := p.manifest
	if m.Head > 0 {
		data, err := appendlog.CommittedHead(p.cfg.CoreRoot, p.cfg.SliceSpan, appendlog.CoreBounds{
			Head: m.Head, SliceDataEnd: m.SliceDataEnd, SliceIndexLen: m.SliceIndexLen,
		})
		if err != nil {
			return fmt.Errorf("recover core storage to committed block %d: %w", m.Head, err)
		}
		id, err := p.cfg.HeadID(data)
		if err != nil {
			return fmt.Errorf("recover core storage: block ID of block %d: %w", m.Head, err)
		}
		if id != m.HeadID {
			return fmt.Errorf("recover core storage: committed head block %d is %x, manifest commits %x", m.Head, id, m.HeadID)
		}
	}
	// Readers must leave an interrupted reset's old epoch before anything above the new head is removed.
	if err := p.publishView(); err != nil {
		return err
	}
	if err := p.fault(StepRecoveryPublished); err != nil {
		return err
	}
	report, err := appendlog.TruncateToCommitted(p.cfg.CoreRoot, p.cfg.SliceSpan, appendlog.CoreBounds{
		Head: m.Head, SliceDataEnd: m.SliceDataEnd, SliceIndexLen: m.SliceIndexLen,
	})
	if err != nil {
		return fmt.Errorf("recover core storage to committed block %d: %w", m.Head, err)
	}
	if report.Changed() {
		logger.Printf("store", "Recovered to committed block %d: removed %d uncommitted slices, %d data bytes, %d index entries",
			m.Head, len(report.RemovedSlices), report.DataBytesCut, report.IndexEntriesCut)
	}
	cut, err := abicache.TruncateTo(p.cfg.ABIRoot, m.ABIDataEnd, m.ABIIndexLen)
	if err != nil {
		return fmt.Errorf("recover ABI cache to committed block %d: %w", m.Head, err)
	}
	if cut {
		logger.Printf("store", "Recovered ABI cache to %d committed entries", m.ABIIndexLen)
	}
	if p.rewriteBindings {
		return p.recordChainID()
	}
	return nil
}

// AdoptionBoundary finds where a store without a manifest would be adopted and checks, without changing anything, that the head slice and the ABI cache can be adopted there.
func AdoptionBoundary(coreRoot, abiRoot string, span uint32) (a appendlog.Adoption, abiEnd uint64, abiLen uint32, err error) {
	if a, err = appendlog.FindAdoptionBoundary(coreRoot, span); err != nil {
		return a, 0, 0, fmt.Errorf("adopt existing store: %w", err)
	}
	if a.Head > 0 {
		if _, err = appendlog.CommittedHead(coreRoot, span, a.CoreBounds); err != nil {
			return a, 0, 0, fmt.Errorf("adopt existing store at block %d: %w", a.Head, err)
		}
		for _, name := range []string{"abis.index", "abis.dat"} {
			if _, err = os.Stat(filepath.Join(abiRoot, name)); err != nil {
				return a, 0, 0, fmt.Errorf("adopt existing store: core storage holds history through block %d but %s is missing; restore the ABI cache that belongs to this store",
					a.Head, filepath.Join(abiRoot, name))
			}
		}
	}
	if abiEnd, abiLen, err = abicache.CommittedBounds(abiRoot, a.Head); err != nil {
		return a, 0, 0, fmt.Errorf("adopt existing ABI cache: %w", err)
	}
	return a, abiEnd, abiLen, nil
}

func (p *Publisher) adoptStore() error {
	a, abiEnd, abiLen, err := AdoptionBoundary(p.cfg.CoreRoot, p.cfg.ABIRoot, p.cfg.SliceSpan)
	if err != nil {
		return err
	}
	m := &coremanifest.Manifest{
		CoreUUID: p.core.CoreUUID, ABIUUID: p.core.ABIUUID, Epoch: 1,
		Head: a.Head, SliceDataEnd: a.SliceDataEnd, SliceIndexLen: a.SliceIndexLen,
		ABIIndexLen: abiLen, ABIDataEnd: abiEnd,
	}
	if a.Head > 0 {
		if m.HeadID, err = p.cfg.HeadID(a.HeadData); err != nil {
			return fmt.Errorf("adopt existing store: block ID of block %d: %w", a.Head, err)
		}
	}
	if _, err := appendlog.TruncateToCommitted(p.cfg.CoreRoot, p.cfg.SliceSpan, a.CoreBounds); err != nil {
		return fmt.Errorf("adopt existing store at block %d: %w", a.Head, err)
	}
	if _, err := abicache.TruncateTo(p.cfg.ABIRoot, abiEnd, abiLen); err != nil {
		return fmt.Errorf("adopt existing ABI cache: %w", err)
	}
	if err := p.writeBindings(StepCoreBindingWritten); err != nil {
		return err
	}
	if err := coremanifest.WriteManifest(p.cfg.CoreRoot, m); err != nil {
		return err
	}
	p.manifest, p.adopt, p.rewriteBindings = m, false, false
	if a.Head > 0 {
		logger.Printf("store", "Adopted existing store at block %d (store %s)", a.Head, coremanifest.FormatUUID(p.core.CoreUUID))
	} else {
		logger.Printf("store", "Initialized empty store %s", coremanifest.FormatUUID(p.core.CoreUUID))
	}
	return nil
}

func (p *Publisher) recordChainID() error {
	if err := p.writeBindings(StepChainIDCoreWritten); err != nil {
		return err
	}
	p.rewriteBindings = false
	logger.Printf("store", "Recorded chain ID %x in the store binding", p.core.ChainID)
	return nil
}

// writeBindings writes the core root first; ResolvePair finishes the pair after an interruption between the two.
func (p *Publisher) writeBindings(between Step) error {
	if err := coremanifest.WriteBinding(p.cfg.CoreRoot, p.core); err != nil {
		return err
	}
	if err := p.fault(between); err != nil {
		return err
	}
	return coremanifest.WriteBinding(p.cfg.ABIRoot, p.abi)
}

func (p *Publisher) fault(s Step) error {
	if p.FaultHook == nil {
		return nil
	}
	return p.FaultHook(s)
}

// Commit syncs the ABI cache, then core storage, then publishes the manifest; false means nothing was new.
func (p *Publisher) Commit(core CoreStore, abi ABIStore) (bool, error) {
	abiEnd, abiLen, err := abi.SyncBounds()
	if err != nil {
		return false, fmt.Errorf("commit: ABI cache: %w", err)
	}
	if err := p.fault(StepABISynced); err != nil {
		return false, err
	}
	cs, err := core.SyncForCommit()
	if err != nil {
		return false, fmt.Errorf("commit: core storage: %w", err)
	}
	if err := p.fault(StepCoreSynced); err != nil {
		return false, err
	}

	cur := p.manifest
	if cs.Head < cur.Head {
		return false, fmt.Errorf("commit: core head %d is below committed head %d", cs.Head, cur.Head)
	}
	if abiLen < cur.ABIIndexLen || abiEnd < cur.ABIDataEnd {
		return false, fmt.Errorf("commit: ABI cache shrank below its committed extent")
	}
	if cs.Head == cur.Head && cs.SliceDataEnd == cur.SliceDataEnd && abiEnd == cur.ABIDataEnd && abiLen == cur.ABIIndexLen {
		return false, nil
	}
	next := *cur
	next.Head, next.SliceDataEnd, next.SliceIndexLen = cs.Head, cs.SliceDataEnd, cs.SliceIndexLen
	next.ABIDataEnd, next.ABIIndexLen = abiEnd, abiLen
	if cs.Head != cur.Head {
		if cs.HeadData == nil {
			return false, fmt.Errorf("commit: head moved to %d without its block bytes", cs.Head)
		}
		if next.HeadID, err = p.cfg.HeadID(cs.HeadData); err != nil {
			return false, fmt.Errorf("commit: block ID of block %d: %w", cs.Head, err)
		}
	}
	if err := coremanifest.WriteManifest(p.cfg.CoreRoot, &next); err != nil {
		return false, fmt.Errorf("commit: manifest: %w", err)
	}
	p.manifest = &next
	if err := p.fault(StepManifestWritten); err != nil {
		return true, err
	}
	if err := p.publishView(); err != nil {
		return true, fmt.Errorf("commit: %w", err)
	}
	if err := p.fault(StepPublishedWritten); err != nil {
		return true, err
	}
	core.MarkPublished(next.Head)
	return true, nil
}

func removeStrayTemps(dir string, names ...string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, e := range entries {
		for _, name := range names {
			if strings.HasPrefix(e.Name(), "."+name+".tmp-") {
				os.Remove(filepath.Join(dir, e.Name()))
			}
		}
	}
}

// eraseRoot removes everything under root except its lock file and the other root when nested inside it.
func eraseRoot(root, keep string) error {
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, e := range entries {
		path := filepath.Join(root, e.Name())
		if e.Name() == coremanifest.LockName || path == keep || strings.HasPrefix(keep, path+string(filepath.Separator)) {
			continue
		}
		if err := os.RemoveAll(path); err != nil {
			return err
		}
	}
	return coremanifest.SyncDir(root)
}
