package follower

import (
	"errors"
	"sync/atomic"
	"time"

	"github.com/greymass/roborovski/libraries/abicache"
	"github.com/greymass/roborovski/libraries/coremanifest"
	"github.com/greymass/roborovski/libraries/logger"
)

var errNoABIView = errors.New("no published view")

type abiStatus struct{ err error }

// ABICache serves the ABI cache bound to the followed store, and only while it holds what the served view commits.
type ABICache struct {
	root   string
	store  *Store
	reader atomic.Pointer[abicache.Reader]
	status atomic.Pointer[abiStatus]

	logged    string
	loggedAt  time.Time
	wasReady  bool
	announced bool
}

func newABICache(root string, store *Store) *ABICache {
	c := &ABICache{root: root, store: store}
	c.status.Store(&abiStatus{err: errNoABIView})
	return c
}

func (c *ABICache) Path() string { return c.root }

// Reader returns the verified cache, or nil while Err says why it is not served.
func (c *ABICache) Reader() *abicache.Reader { return c.reader.Load() }

func (c *ABICache) Err() error { return c.status.Load().err }

func (c *ABICache) limit() (uint32, bool) {
	if m := c.store.Manifest(); m != nil {
		return m.ABIIndexLen, true
	}
	return 0, true
}

func (c *ABICache) poll() {
	m := c.store.Manifest()
	if m == nil || c.store.State() == NotReady {
		c.fail(errNoABIView)
		return
	}
	if err := abicache.VerifyCommitted(c.store.root, c.root, m); err != nil {
		// A reset publishes its new epoch before it shortens the cache, so a check against the old view can fail once.
		if p, perr := coremanifest.ReadPublished(c.store.root); perr == nil && *p != *m {
			return
		}
		c.fail(err)
		return
	}
	if c.reader.Load() == nil {
		r, err := abicache.NewReader(c.root)
		if err != nil {
			c.fail(err)
			return
		}
		if err := r.SetLimit(c.limit); err != nil {
			r.Close()
			c.fail(err)
			return
		}
		c.reader.Store(r)
	}
	c.status.Store(&abiStatus{})
	metricABIHead.Set(float64(m.Head))
	if !c.wasReady {
		logger.Printf("startup", "ABI cache %s: serving through block %d (bound to store %s)", c.root, m.Head, coremanifest.FormatUUID(m.CoreUUID))
		c.wasReady, c.announced, c.logged = true, true, ""
	}
}

func (c *ABICache) fail(err error) {
	if r := c.reader.Swap(nil); r != nil {
		r.Close()
	}
	c.status.Store(&abiStatus{err: err})
	metricABIHead.Set(0)
	if err == errNoABIView && !c.announced {
		return
	}
	msg := err.Error()
	if c.wasReady || (msg != c.logged && time.Since(c.loggedAt) >= time.Minute) {
		logger.Printf("warning", "ABI cache %s not served: %v", c.root, err)
		c.logged, c.loggedAt = msg, time.Now()
	}
	c.wasReady, c.announced = false, true
}

func (c *ABICache) close() {
	if r := c.reader.Swap(nil); r != nil {
		r.Close()
	}
}
