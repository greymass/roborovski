package internal

import (
	"container/list"
	"sync"
)

type mappedPartitions struct {
	limit int
	mu    sync.Mutex
	order *list.List
}

func newMappedPartitions(limit int) *mappedPartitions {
	return &mappedPartitions{limit: limit, order: list.New()}
}

// add, touch and remove run with p.mu held; evict runs with no partition lock held.
func (m *mappedPartitions) add(p *Partition) {
	if m.limit == 0 {
		return
	}
	m.mu.Lock()
	if p.lruElem == nil {
		p.lruElem = m.order.PushFront(p)
	}
	m.mu.Unlock()
}

func (m *mappedPartitions) touch(p *Partition) {
	if m.limit == 0 {
		return
	}
	m.mu.Lock()
	if p.lruElem != nil {
		m.order.MoveToFront(p.lruElem)
	}
	m.mu.Unlock()
}

func (m *mappedPartitions) remove(p *Partition) {
	if m.limit == 0 {
		return
	}
	m.mu.Lock()
	if p.lruElem != nil {
		m.order.Remove(p.lruElem)
		p.lruElem = nil
	}
	m.mu.Unlock()
}

func (m *mappedPartitions) evict() {
	if m.limit == 0 {
		return
	}
	for {
		m.mu.Lock()
		if m.order.Len() <= m.limit {
			m.mu.Unlock()
			return
		}
		victim := m.order.Remove(m.order.Back()).(*Partition)
		victim.lruElem = nil
		m.mu.Unlock()

		victim.mu.Lock()
		m.mu.Lock()
		readded := victim.lruElem != nil
		m.mu.Unlock()
		if !readded {
			victim.Unload()
		}
		victim.mu.Unlock()
	}
}
