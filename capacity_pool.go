package retry

import (
	"sync"
	"time"
)

type capacityPool struct {
	available      int64
	maxCapacity    int64
	refillAmount   int64
	refillInterval time.Duration
	lastRefill     time.Time
	now            func() time.Time
	mu             sync.Mutex
}

func newCapacityPool(maxCapacity, refillAmount int64, refillInterval time.Duration) *capacityPool {
	return &capacityPool{
		available:      maxCapacity,
		maxCapacity:    maxCapacity,
		refillAmount:   refillAmount,
		refillInterval: refillInterval,
		lastRefill:     time.Now(),
		now:            time.Now,
	}
}

func (p *capacityPool) unlimited() bool {
	return p.maxCapacity < 0
}

func (p *capacityPool) acquire(cost int64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.unlimited() {
		return true
	}

	p.refillLocked()

	if p.available < cost {
		return false
	}

	p.available -= cost
	return true
}

func (p *capacityPool) release(cost int64) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.unlimited() {
		return
	}

	p.refillLocked()
	p.addLocked(cost)
}

func (p *capacityPool) addLocked(tokens int64) {
	if tokens >= p.maxCapacity-p.available {
		p.available = p.maxCapacity
		return
	}

	p.available += tokens
}

func (p *capacityPool) refillLocked() {
	if p.refillInterval <= 0 || p.refillAmount <= 0 {
		return
	}

	intervals := int64(p.now().Sub(p.lastRefill) / p.refillInterval)
	if intervals <= 0 {
		return
	}
	p.lastRefill = p.lastRefill.Add(time.Duration(intervals) * p.refillInterval)

	if headroom := p.maxCapacity - p.available; intervals > headroom/p.refillAmount {
		p.available = p.maxCapacity
		return
	}
	p.available += intervals * p.refillAmount
}
