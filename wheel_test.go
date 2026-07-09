package wheel

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestWheel(t *testing.T, opts ...Option) *Wheel {
	t.Helper()
	base := []Option{
		WithTickDuration(5 * time.Millisecond),
		WithWheelSize(64),
		WithWorkers(4),
	}
	w, err := New(append(base, opts...)...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	w.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = w.Stop(ctx)
	})
	return w
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("condition not met within %v", timeout)
}

func TestOptionValidation(t *testing.T) {
	cases := []struct {
		name string
		opt  Option
	}{
		{"zero tick", WithTickDuration(0)},
		{"negative tick", WithTickDuration(-time.Second)},
		{"non power-of-two size", WithWheelSize(1000)},
		{"zero size", WithWheelSize(0)},
		{"zero workers", WithWorkers(0)},
		{"zero batch", WithBatchSize(0)},
		{"negative queue", WithQueueCapacity(-1)},
		{"nil wait strategy", WithWaitStrategy(nil)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(tc.opt); err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

func TestScheduleLifecycleErrors(t *testing.T) {
	w, err := New()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.ScheduleAfter(time.Second, func() {}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("before start: got %v, want ErrNotStarted", err)
	}
	w.Start()
	if _, err := w.ScheduleAfter(time.Second, nil); !errors.Is(err, ErrNilTask) {
		t.Fatalf("nil task: got %v, want ErrNilTask", err)
	}
	if _, err := w.ScheduleEvery(0, 0, func() {}); !errors.Is(err, ErrInvalidPeriod) {
		t.Fatalf("zero period: got %v, want ErrInvalidPeriod", err)
	}
	if err := w.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if _, err := w.ScheduleAfter(time.Second, func() {}); !errors.Is(err, ErrStopped) {
		t.Fatalf("after stop: got %v, want ErrStopped", err)
	}
}

func TestFiresNearDeadline(t *testing.T) {
	w := newTestWheel(t)
	var firedAt atomic.Int64
	deadline := time.Now().Add(50 * time.Millisecond)
	if _, err := w.ScheduleAt(deadline, func() {
		firedAt.Store(time.Now().UnixNano())
	}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool { return firedAt.Load() != 0 })
	lag := time.Duration(firedAt.Load() - deadline.UnixNano())
	if lag < -time.Duration(w.cfg.tickDuration) {
		t.Fatalf("fired %v before deadline", -lag)
	}
	if lag > 200*time.Millisecond {
		t.Fatalf("fired %v after deadline", lag)
	}
}

func TestPastDeadlineFiresNextTick(t *testing.T) {
	w := newTestWheel(t)
	var fired atomic.Bool
	if _, err := w.ScheduleAt(time.Now().Add(-time.Hour), func() { fired.Store(true) }); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, fired.Load)
}

func TestCancel(t *testing.T) {
	w := newTestWheel(t)
	var fired atomic.Bool
	to, err := w.ScheduleAfter(100*time.Millisecond, func() { fired.Store(true) })
	if err != nil {
		t.Fatal(err)
	}
	if !to.Cancel() {
		t.Fatal("first Cancel returned false")
	}
	if to.Cancel() {
		t.Fatal("second Cancel returned true, want idempotent false")
	}
	if got := to.State(); got != Cancelled {
		t.Fatalf("state = %v, want cancelled", got)
	}
	time.Sleep(250 * time.Millisecond)
	if fired.Load() {
		t.Fatal("cancelled timeout fired")
	}
}

func TestCancelAfterFire(t *testing.T) {
	w := newTestWheel(t)
	var fired atomic.Bool
	to, err := w.ScheduleAfter(10*time.Millisecond, func() { fired.Store(true) })
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, fired.Load)
	waitFor(t, time.Second, func() bool { return to.State() == Expired })
	if to.Cancel() {
		t.Fatal("Cancel after expiry returned true")
	}
}

func TestPeriodicReArmAndCancel(t *testing.T) {
	w := newTestWheel(t)
	var fires atomic.Int64
	to, err := w.ScheduleEvery(10*time.Millisecond, 20*time.Millisecond, func() {
		fires.Add(1)
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool { return fires.Load() >= 5 })
	if got := to.State(); got != Pending {
		t.Fatalf("periodic state = %v, want pending until cancelled", got)
	}
	to.Cancel()
	settled := fires.Load()
	time.Sleep(150 * time.Millisecond)
	// One in-flight fire may land right at cancel; it must not keep going.
	if fires.Load() > settled+1 {
		t.Fatalf("periodic kept firing after cancel: %d -> %d", settled, fires.Load())
	}
}

func TestBatchingChunksAndDeliversAll(t *testing.T) {
	const n, batchSize = 1000, 64
	var mu sync.Mutex
	var sizes []int
	total := atomic.Int64{}
	w := newTestWheel(t,
		WithBatchSize(batchSize),
		WithBatchHandler(func(batch []*Timeout) {
			mu.Lock()
			sizes = append(sizes, len(batch))
			mu.Unlock()
			total.Add(int64(len(batch)))
		}),
	)
	at := time.Now().Add(50 * time.Millisecond) // same tick for all
	for i := 0; i < n; i++ {
		if _, err := w.ScheduleAt(at, func() {}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 5*time.Second, func() bool { return total.Load() == n })
	mu.Lock()
	defer mu.Unlock()
	for _, s := range sizes {
		if s > batchSize {
			t.Fatalf("batch of %d exceeds BatchSize %d", s, batchSize)
		}
	}
}

func TestScheduleBatchPayload(t *testing.T) {
	var mu sync.Mutex
	got := map[int]bool{}
	w := newTestWheel(t, WithBatchHandler(func(batch []*Timeout) {
		mu.Lock()
		defer mu.Unlock()
		for _, to := range batch {
			if id, ok := to.Payload().(int); ok {
				got[id] = true
			} else {
				to.Run() // task-style timeouts still execute
			}
		}
	}))
	var taskRan atomic.Bool
	for i := 0; i < 100; i++ {
		if _, err := w.ScheduleBatchAfter(20*time.Millisecond, i); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := w.ScheduleAfter(20*time.Millisecond, func() { taskRan.Store(true) }); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == 100 && taskRan.Load()
	})
}

func TestScheduleBatchRequiresHandler(t *testing.T) {
	w := newTestWheel(t)
	if _, err := w.ScheduleBatchAfter(time.Second, 1); !errors.Is(err, ErrNoBatchHandler) {
		t.Fatalf("got %v, want ErrNoBatchHandler", err)
	}
}

func TestInt64TickMathNoOverflow(t *testing.T) {
	// Regression for the upstream Java library's int overflow: placement
	// math for a deadline more than 2^31 ticks away must stay exact.
	w, err := New(WithTickDuration(time.Millisecond), WithWheelSize(1024))
	if err != nil {
		t.Fatal(err)
	}
	w.startNanos = 0
	const farTicks = int64(math.MaxInt32) + 12345 // > 2^31 ticks ≈ 24.8 days at 1ms
	to := &Timeout{wheel: w}
	to.deadline.Store(farTicks * int64(time.Millisecond))
	w.place(to, 1)
	if to.deadlineTicks != farTicks {
		t.Fatalf("deadlineTicks = %d, want %d", to.deadlineTicks, farTicks)
	}
	wantRounds := (farTicks - 1) / 1024
	if to.remainingRounds != wantRounds {
		t.Fatalf("remainingRounds = %d, want %d", to.remainingRounds, wantRounds)
	}
	if to.bucket != &w.buckets[farTicks&w.mask] {
		t.Fatal("timeout placed in wrong bucket")
	}
}

func TestLongHorizonUsesRounds(t *testing.T) {
	// Deadline beyond wheelSize*tick forces remainingRounds > 0; it must
	// still fire (and not a full round early).
	w := newTestWheel(t, WithTickDuration(5*time.Millisecond), WithWheelSize(8))
	var fired atomic.Int64
	delay := 120 * time.Millisecond // 24 ticks on an 8-slot wheel = 3 rounds
	start := time.Now()
	if _, err := w.ScheduleAfter(delay, func() { fired.Store(time.Since(start).Nanoseconds()) }); err != nil {
		t.Fatal(err)
	}
	time.Sleep(60 * time.Millisecond)
	if fired.Load() != 0 {
		t.Fatal("fired a round early")
	}
	waitFor(t, 2*time.Second, func() bool { return fired.Load() != 0 })
	if got := time.Duration(fired.Load()); got < delay-10*time.Millisecond {
		t.Fatalf("fired after %v, want >= %v", got, delay)
	}
}

func TestNoDriftOverManyTicks(t *testing.T) {
	// Jitter correction: after N ticks the wheel's tick count must track
	// wall-clock elapsed/tickDuration, not accumulate per-tick lateness.
	const tick = 5 * time.Millisecond
	w := newTestWheel(t, WithTickDuration(tick))
	start := time.Now()
	time.Sleep(400 * time.Millisecond)
	elapsedTicks := int64(time.Since(start) / tick)
	got := w.Stats().CurrentTick
	if diff := elapsedTicks - got; diff < -4 || diff > 4 {
		t.Fatalf("currentTick = %d, elapsed ticks = %d (drift %d)", got, elapsedTicks, diff)
	}
}

func TestPanicRecovered(t *testing.T) {
	w := newTestWheel(t)
	var after atomic.Bool
	if _, err := w.ScheduleAfter(10*time.Millisecond, func() { panic("boom") }); err != nil {
		t.Fatal(err)
	}
	if _, err := w.ScheduleAfter(30*time.Millisecond, func() { after.Store(true) }); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, after.Load)
	if w.Stats().Panics != 1 {
		t.Fatalf("panics = %d, want 1", w.Stats().Panics)
	}
}

func TestStatsCounters(t *testing.T) {
	w := newTestWheel(t)
	var fired atomic.Int64
	for i := 0; i < 10; i++ {
		if _, err := w.ScheduleAfter(20*time.Millisecond, func() { fired.Add(1) }); err != nil {
			t.Fatal(err)
		}
	}
	c, err := w.ScheduleAfter(time.Hour, func() {})
	if err != nil {
		t.Fatal(err)
	}
	c.Cancel()
	waitFor(t, 2*time.Second, func() bool { return fired.Load() == 10 })
	waitFor(t, 2*time.Second, func() bool { return w.Stats().Expired == 10 })
	s := w.Stats()
	if s.Scheduled != 11 || s.Cancelled != 1 || s.Pending != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

func TestConcurrentScheduleAndCancel(t *testing.T) {
	w := newTestWheel(t, WithTickDuration(2*time.Millisecond))
	const goroutines, perG = 16, 200
	var fired atomic.Int64
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				to, err := w.ScheduleAfter(time.Duration(i%20)*time.Millisecond, func() { fired.Add(1) })
				if err != nil {
					t.Error(err)
					return
				}
				if i%3 == 0 {
					to.Cancel()
				}
			}
		}(g)
	}
	wg.Wait()
	waitFor(t, 10*time.Second, func() bool {
		s := w.Stats()
		return s.Expired+s.Cancelled == s.Scheduled
	})
	s := w.Stats()
	if s.Scheduled != goroutines*perG {
		t.Fatalf("scheduled = %d, want %d", s.Scheduled, goroutines*perG)
	}
	if fired.Load() != s.Expired {
		t.Fatalf("fired = %d, expired = %d", fired.Load(), s.Expired)
	}
}

func TestStopDrainsInFlight(t *testing.T) {
	w, err := New(WithTickDuration(5*time.Millisecond), WithWorkers(2))
	if err != nil {
		t.Fatal(err)
	}
	w.Start()
	var done atomic.Int64
	for i := 0; i < 50; i++ {
		if _, err := w.ScheduleAfter(10*time.Millisecond, func() {
			time.Sleep(2 * time.Millisecond)
			done.Add(1)
		}); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 2*time.Second, func() bool { return done.Load() > 0 })
	expiredAtStop := w.Stats().Expired
	if err := w.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if done.Load() < expiredAtStop {
		t.Fatalf("Stop returned before draining: done=%d expired=%d", done.Load(), expiredAtStop)
	}
	if err := w.Stop(context.Background()); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
}

func TestStopNeverStarted(t *testing.T) {
	w, err := New()
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Stop(context.Background()); err != nil {
		t.Fatalf("Stop on never-started wheel: %v", err)
	}
}
