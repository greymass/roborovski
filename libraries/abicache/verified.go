package abicache

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/greymass/roborovski/libraries/coremanifest"
)

type VerifiedState int

const (
	NotServed VerifiedState = iota
	Served
	ServedUnverified
)

func (s VerifiedState) String() string {
	switch s {
	case Served:
		return "ready"
	case ServedUnverified:
		return "unverified"
	default:
		return "not_ready"
	}
}

var ErrNotConfigured = errors.New("no ABI cache is configured")

type verifiedStatus struct {
	state VerifiedState
	err   error
	note  string
}

// Verified serves the ABI cache only while it is bound to the local store under coreRoot and holds what its published view commits; with no manifest to check against it serves the cache unverified.
type Verified struct {
	coreRoot string
	abiRoot  string
	onChange func(state VerifiedState, detail string)

	reader atomic.Pointer[Reader]
	status atomic.Pointer[verifiedStatus]

	pollMu   sync.Mutex
	limit    func() (uint32, bool)
	reported VerifiedState
	logged   string
	loggedAt time.Time
	started  bool

	stop chan struct{}
	done chan struct{}
}

// NewVerified checks the cache once before returning. onChange, if set, hears each change of state, and a changed refusal at most once a minute.
func NewVerified(coreRoot, abiRoot string, onChange func(state VerifiedState, detail string)) *Verified {
	v := &Verified{coreRoot: coreRoot, abiRoot: abiRoot, onChange: onChange}
	if coreRoot != "" {
		v.limit = ManifestLimit(coreRoot)
	}
	v.status.Store(&verifiedStatus{state: NotServed, err: errors.New("not checked yet")})
	v.Poll()
	return v
}

func (v *Verified) Path() string {
	if v == nil {
		return ""
	}
	return v.abiRoot
}

// Reader returns the cache while it is served, or nil.
func (v *Verified) Reader() *Reader {
	if v == nil {
		return nil
	}
	return v.reader.Load()
}

// Err says why the cache is not served, or is nil while it is.
func (v *Verified) Err() error {
	if v == nil {
		return ErrNotConfigured
	}
	return v.status.Load().err
}

func (v *Verified) State() VerifiedState {
	if v == nil {
		return NotServed
	}
	return v.status.Load().state
}

// Poll verifies the cache against the store's current published view and serves or withdraws it.
func (v *Verified) Poll() {
	v.pollMu.Lock()
	defer v.pollMu.Unlock()

	if v.coreRoot == "" {
		v.serve(ServedUnverified, "the history source is not a local store, so the ABI cache cannot be checked against it")
		return
	}
	if !coremanifest.HasManifest(v.coreRoot) {
		v.serve(ServedUnverified, fmt.Sprintf("%s has no manifest, so the ABI cache cannot be checked against it", v.coreRoot))
		return
	}
	m, err := coremanifest.ReadPublished(v.coreRoot)
	if err != nil {
		v.fail(fmt.Errorf("core %s: %w", v.coreRoot, err))
		return
	}
	if err := VerifyCommitted(v.coreRoot, v.abiRoot, m); err != nil {
		// A reset publishes its new epoch before it shortens the cache, so a check against the old view can fail once.
		if p, perr := coremanifest.ReadPublished(v.coreRoot); perr == nil && *p != *m {
			return
		}
		v.fail(err)
		return
	}
	v.serve(Served, fmt.Sprintf("bound to store %s through block %d", coremanifest.FormatUUID(m.CoreUUID), m.Head))
}

func (v *Verified) serve(state VerifiedState, note string) {
	cur := v.status.Load()
	if cur.state != state {
		v.closeReader()
	}
	if v.reader.Load() == nil {
		r, err := NewReader(v.abiRoot)
		if err != nil {
			v.fail(err)
			return
		}
		if v.limit != nil {
			if err := r.SetLimit(v.limit); err != nil {
				r.Close()
				v.fail(err)
				return
			}
		}
		v.reader.Store(r)
	}
	if cur.state != state || cur.note != note {
		v.status.Store(&verifiedStatus{state: state, note: note})
	}
	if !v.started || v.reported != state {
		v.report(state, note)
	}
}

func (v *Verified) fail(err error) {
	v.closeReader()
	v.status.Store(&verifiedStatus{state: NotServed, err: err})
	msg := err.Error()
	if !v.started || v.reported != NotServed || (msg != v.logged && time.Since(v.loggedAt) >= time.Minute) {
		v.report(NotServed, msg)
		v.logged, v.loggedAt = msg, time.Now()
	}
}

func (v *Verified) report(state VerifiedState, detail string) {
	v.started, v.reported = true, state
	if v.onChange != nil {
		v.onChange(state, detail)
	}
}

func (v *Verified) closeReader() {
	if r := v.reader.Swap(nil); r != nil {
		r.Close()
	}
}

// Run polls every interval until Close.
func (v *Verified) Run(interval time.Duration) {
	v.pollMu.Lock()
	if v.stop != nil {
		v.pollMu.Unlock()
		return
	}
	v.stop, v.done = make(chan struct{}), make(chan struct{})
	stop, done := v.stop, v.done
	v.pollMu.Unlock()
	go func() {
		defer close(done)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				v.Poll()
			}
		}
	}()
}

func (v *Verified) Close() {
	if v == nil {
		return
	}
	v.pollMu.Lock()
	stop, done := v.stop, v.done
	v.stop = nil
	v.pollMu.Unlock()
	if stop != nil {
		close(stop)
		<-done
	}
	v.pollMu.Lock()
	v.closeReader()
	v.pollMu.Unlock()
}
