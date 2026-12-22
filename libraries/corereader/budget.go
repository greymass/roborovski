package corereader

import (
	"sync"
	"unsafe"
)

const (
	sliceExtractFactor   = 2.5
	seedBytesPerGlobal   = 128.0
	bytesPerGlobalWeight = 0.25
)

type byteBudget struct {
	mu      sync.Mutex
	limit   int64
	used    int64
	maxUsed int64
	wake    chan struct{}
}

func newByteBudget(limit int64) *byteBudget {
	return &byteBudget{limit: limit, wake: make(chan struct{})}
}

// acquire waits until n fits in the budget, or admits n alone when nothing else is held.
func (b *byteBudget) acquire(n int64, abort <-chan struct{}) bool {
	for {
		b.mu.Lock()
		if b.used == 0 || b.used+n <= b.limit {
			b.add(n)
			b.mu.Unlock()
			return true
		}
		wake := b.wake
		b.mu.Unlock()
		select {
		case <-wake:
		case <-abort:
			return false
		}
	}
}

func (b *byteBudget) grow(n int64) {
	b.mu.Lock()
	b.add(n)
	b.mu.Unlock()
}

func (b *byteBudget) add(n int64) {
	b.used += n
	if b.used > b.maxUsed {
		b.maxUsed = b.used
	}
}

func (b *byteBudget) release(n int64) {
	if n <= 0 {
		return
	}
	b.mu.Lock()
	b.used -= n
	close(b.wake)
	b.wake = make(chan struct{})
	b.mu.Unlock()
}

func (b *byteBudget) inUse() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

func (b *byteBudget) peak() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.maxUsed
}

type sliceCoster struct {
	mu             sync.Mutex
	bytesPerGlobal float64
}

func newSliceCoster() *sliceCoster {
	return &sliceCoster{bytesPerGlobal: seedBytesPerGlobal}
}

func (c *sliceCoster) estimate(globals uint64) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return int64(float64(globals) * c.bytesPerGlobal * sliceExtractFactor)
}

func (c *sliceCoster) learn(globals uint64, held int64) {
	if globals == 0 || held <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	observed := float64(held) / float64(globals)
	c.bytesPerGlobal += bytesPerGlobalWeight * (observed - c.bytesPerGlobal)
}

func blocksHeldBytes(blocks []Block) int64 {
	held := int64(len(blocks)) * int64(unsafe.Sizeof(Block{}))
	for i := range blocks {
		b := &blocks[i]
		held += int64(cap(b.Actions))*int64(unsafe.Sizeof(Action{})) +
			int64(cap(b.Executions))*int64(unsafe.Sizeof(ContractExecution{}))
		if b.rawBlock != nil {
			held += int64(cap(b.rawBlock.rawData))
		}
	}
	return held
}
