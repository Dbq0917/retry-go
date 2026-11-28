package retry

import (
	"math"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestCapacityPoolAcquireRelease(t *testing.T) {
	t.Run("limited capacity", func(t *testing.T) {
		p := newCapacityPool(10, 0, 0)

		ok := p.acquire(5)
		assert.True(t, ok)
		assert.Equal(t, int64(5), p.available)

		ok = p.acquire(6)
		assert.False(t, ok)
		assert.Equal(t, int64(5), p.available, "available should not change on failed acquire")

		p.release(5)
		assert.Equal(t, int64(10), p.available)

		ok = p.acquire(6)
		assert.True(t, ok)
		assert.Equal(t, int64(4), p.available)
	})

	t.Run("release is capped by maxCapacity", func(t *testing.T) {
		p := newCapacityPool(10, 0, 0)
		p.release(5)
		assert.Equal(t, int64(10), p.available)
	})

	t.Run("zero cost is allowed", func(t *testing.T) {
		p := newCapacityPool(10, 0, 0)
		assert.True(t, p.acquire(0))
		assert.Equal(t, int64(10), p.available)
		p.release(0)
		assert.Equal(t, int64(10), p.available)
	})

	t.Run("unlimited capacity", func(t *testing.T) {
		p := newCapacityPool(-1, 0, 0)
		assert.Equal(t, int64(-1), p.maxCapacity)

		ok := p.acquire(1_000_000)
		assert.True(t, ok)
		assert.Equal(t, int64(-1), p.available, "available should remain unchanged for unlimited capacity")

		p.release(1_000_000)
		assert.Equal(t, int64(-1), p.available, "release should be a no-op for unlimited capacity")
	})
}

func TestCapacityPoolReleaseDoesNotOverflow(t *testing.T) {
	for _, c := range []struct {
		name     string
		acquire  int64
		release  int64
		expected int64
	}{
		{"release far above headroom", 1, math.MaxInt64, math.MaxInt64},
		{"release exactly the headroom", 10, 10, math.MaxInt64},
		{"release below the headroom", 10, 9, math.MaxInt64 - 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := newCapacityPool(math.MaxInt64, 0, 0)
			assert.True(t, p.acquire(c.acquire))
			p.release(c.release)
			assert.Equal(t, c.expected, p.available)
		})
	}
}

func TestCapacityPoolRefill(t *testing.T) {
	newRefillPool := func(now *time.Time, refillAmount int64, refillInterval time.Duration) *capacityPool {
		p := newCapacityPool(10, refillAmount, refillInterval)
		p.now = func() time.Time { return *now }
		p.lastRefill = *now
		return p
	}

	t.Run("refills whole intervals only and keeps the remainder", func(t *testing.T) {
		now := time.Now()
		p := newRefillPool(&now, 2, time.Second)

		assert.True(t, p.acquire(10))
		assert.Equal(t, int64(0), p.available)

		now = now.Add(999 * time.Millisecond)
		assert.False(t, p.acquire(1), "no refill before the first interval elapses")

		now = now.Add(time.Millisecond)
		assert.True(t, p.acquire(1))
		assert.Equal(t, int64(1), p.available, "one interval refills RefillAmount tokens")

		now = now.Add(2500 * time.Millisecond)
		assert.True(t, p.acquire(4))
		assert.Equal(t, int64(1), p.available, "2.5 intervals refill only 2 whole intervals")

		now = now.Add(500 * time.Millisecond)
		p.release(0)
		assert.Equal(t, int64(3), p.available, "the half-interval remainder is carried over")
	})

	t.Run("refill is capped by maxCapacity", func(t *testing.T) {
		now := time.Now()
		p := newRefillPool(&now, 2, time.Second)

		assert.True(t, p.acquire(10))
		now = now.Add(time.Hour)
		p.release(0)
		assert.Equal(t, int64(10), p.available)
	})

	t.Run("refill runs on acquire and release", func(t *testing.T) {
		now := time.Now()
		p := newRefillPool(&now, 2, time.Second)

		assert.True(t, p.acquire(10))
		now = now.Add(time.Second)
		p.release(0)
		assert.Equal(t, int64(2), p.available)
	})

	t.Run("non-positive interval or amount disables refill", func(t *testing.T) {
		for _, c := range []struct {
			name           string
			refillAmount   int64
			refillInterval time.Duration
		}{
			{"zero interval", 2, 0},
			{"negative interval", 2, -time.Second},
			{"zero amount", 0, time.Second},
			{"negative amount", -2, time.Second},
		} {
			t.Run(c.name, func(t *testing.T) {
				now := time.Now()
				p := newRefillPool(&now, c.refillAmount, c.refillInterval)

				assert.True(t, p.acquire(10))
				now = now.Add(time.Hour)
				assert.False(t, p.acquire(1))
				assert.Equal(t, int64(0), p.available)
			})
		}
	})

	t.Run("refill does not overflow for huge elapsed time", func(t *testing.T) {
		now := time.Now()
		p := newCapacityPool(math.MaxInt64, math.MaxInt64, time.Nanosecond)
		p.now = func() time.Time { return now }
		p.lastRefill = now

		assert.True(t, p.acquire(math.MaxInt64))
		now = now.Add(math.MaxInt64 * time.Nanosecond)
		p.release(0)
		assert.Equal(t, int64(math.MaxInt64), p.available)
	})
}

func TestCapacityPoolConcurrency(t *testing.T) {
	t.Run("limited capacity invariants hold", func(t *testing.T) {
		const max int64 = 3
		p := newCapacityPool(max, 0, 0)

		const goroutines = 32
		const iterations = 2_000

		var wg sync.WaitGroup
		wg.Add(goroutines)
		for g := 0; g < goroutines; g++ {
			go func() {
				defer wg.Done()
				for i := 0; i < iterations; i++ {
					if !p.acquire(1) {
						runtime.Gosched()
						continue
					}

					p.mu.Lock()
					avail := p.available
					p.mu.Unlock()
					assert.GreaterOrEqual(t, avail, int64(0), "available should never be negative")
					assert.LessOrEqual(t, avail, p.maxCapacity, "available should never exceed maxCapacity")

					p.release(1)

					p.mu.Lock()
					avail = p.available
					p.mu.Unlock()
					assert.GreaterOrEqual(t, avail, int64(0), "available should never be negative")
					assert.LessOrEqual(t, avail, p.maxCapacity, "available should never exceed maxCapacity")
				}
			}()
		}
		wg.Wait()

		p.mu.Lock()
		finalAvail := p.available
		p.mu.Unlock()
		assert.GreaterOrEqual(t, finalAvail, int64(0))
		assert.LessOrEqual(t, finalAvail, p.maxCapacity)
	})

	t.Run("unlimited capacity stays unlimited", func(t *testing.T) {
		p := newCapacityPool(-1, 0, 0)

		const goroutines = 32
		const iterations = 2_000

		var wg sync.WaitGroup
		wg.Add(goroutines)
		for g := 0; g < goroutines; g++ {
			go func() {
				defer wg.Done()
				for i := 0; i < iterations; i++ {
					assert.True(t, p.acquire(1))
					p.release(1)
				}
			}()
		}
		wg.Wait()

		p.mu.Lock()
		defer p.mu.Unlock()
		assert.Equal(t, int64(-1), p.maxCapacity)
		assert.Equal(t, int64(-1), p.available)
	})
}
