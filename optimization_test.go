package wheel

// Regression tests pinning the behavior contracts of the optimization
// pass (OPTIMIZATION.md §5): pending-stack FIFO ordering, pooled batch
// buffer reuse, the derived Pending gauge, and partition-hash stability.

import (
	"hash/fnv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestFIFOOrderWithinTick pins the documented guarantee that timeouts due
// at the same tick are delivered in scheduling order: the lock-free
// pending stack pops LIFO, so placePending must reverse it.
func TestFIFOOrderWithinTick(t *testing.T) {
	const n = 100
	w := newTestWheel(t, WithWorkers(1), WithBatchSize(1024))
	var mu sync.Mutex
	var order []int
	at := time.Now().Add(50 * time.Millisecond)
	for i := 0; i < n; i++ {
		i := i
		if _, err := w.ScheduleAt(at, func() {
			mu.Lock()
			order = append(order, i)
			mu.Unlock()
		}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(order) == n
	})
	mu.Lock()
	defer mu.Unlock()
	for i, got := range order {
		if got != i {
			t.Fatalf("order[%d] = %d: same-tick delivery is not in scheduling order", i, got)
		}
	}
}

// TestBatchBufferReuseNoCorruption pins pooled-batch recycling: across
// many waves of batches on recycled buffers, every payload must be
// delivered exactly once with no cross-batch corruption.
func TestBatchBufferReuseNoCorruption(t *testing.T) {
	const n = 10_000
	var delivered sync.Map
	var dups, count atomic.Int64
	w := newTestWheel(t,
		WithTickDuration(2*time.Millisecond),
		WithBatchSize(64), // small batches -> many recycled buffers
		WithBatchHandler(func(batch []*Timeout) {
			for _, to := range batch {
				id := to.Payload().(int)
				if _, loaded := delivered.LoadOrStore(id, true); loaded {
					dups.Add(1)
				}
				count.Add(1)
			}
		}),
	)
	for i := 0; i < n; i++ {
		delay := time.Duration(10+i%40) * time.Millisecond // spread over many ticks
		if _, err := w.ScheduleBatchAfter(delay, i); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 10*time.Second, func() bool { return count.Load() == n })
	if d := dups.Load(); d != 0 {
		t.Fatalf("%d duplicate deliveries: recycled buffers leaked stale entries", d)
	}
	for i := 0; i < n; i++ {
		if _, ok := delivered.Load(i); !ok {
			t.Fatalf("payload %d lost", i)
		}
	}
}

// TestDerivedPendingGauge pins the Pending derivation
// (scheduled - cancelled - completed one-shots) across the mix that makes
// it subtle: fired one-shots, cancelled one-shots, and periodic timeouts,
// which stay pending until cancelled no matter how often they fire.
func TestDerivedPendingGauge(t *testing.T) {
	w := newTestWheel(t)
	var fired atomic.Int64

	for i := 0; i < 5; i++ { // 5 one-shots that fire
		if _, err := w.ScheduleAfter(20*time.Millisecond, func() { fired.Add(1) }); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ { // 3 one-shots cancelled before firing
		to, err := w.ScheduleAfter(time.Hour, func() {})
		if err != nil {
			t.Fatal(err)
		}
		to.Cancel()
	}
	var periodics []*Timeout
	for i := 0; i < 2; i++ { // 2 periodics that keep firing
		to, err := w.ScheduleEvery(10*time.Millisecond, 10*time.Millisecond, func() {})
		if err != nil {
			t.Fatal(err)
		}
		periodics = append(periodics, to)
	}

	waitFor(t, 5*time.Second, func() bool {
		return fired.Load() == 5 && w.Stats().Expired >= 5+10 // periodics fired plenty
	})
	if got := w.Stats().Pending; got != 2 {
		t.Fatalf("Pending = %d, want 2 (only the periodics)", got)
	}
	periodics[0].Cancel()
	waitFor(t, 2*time.Second, func() bool { return w.Stats().Pending == 1 })
	if s := w.Stats(); s.Scheduled != 10 || s.Cancelled != 4 {
		t.Fatalf("stats = %+v", s)
	}
}

// TestFNV1aMatchesStdlib pins routing stability: the inlined hash must be
// bit-identical to hash/fnv's 64a, so partition assignment never changes
// across the optimization.
func TestFNV1aMatchesStdlib(t *testing.T) {
	keys := []string{"", "a", "deal-00042", "deal-99999", "🔥flash-sale🔥",
		"a-rather-long-key-with-many-bytes-to-hash-0123456789"}
	for _, k := range keys {
		h := fnv.New64a()
		_, _ = h.Write([]byte(k))
		if got, want := fnv1a(k), h.Sum64(); got != want {
			t.Fatalf("fnv1a(%q) = %#x, stdlib = %#x", k, got, want)
		}
	}
}
