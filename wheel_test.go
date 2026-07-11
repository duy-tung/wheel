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
	const farTicks = int64(math.MaxInt32) + 12345 // > 2^31 ticks ≈ 24.8 days at 1ms
	to := &Timeout{wheel: w}
	to.deadline.Store(farTicks * int64(time.Millisecond))
	w.place(to, 1, 0) // now = 0, so the full delay is farTicks ticks
	want := farTicks + 1
	if to.deadlineTicks != want {
		t.Fatalf("deadlineTicks = %d, want %d", to.deadlineTicks, want)
	}
	wantRounds := farTicks / 1024
	if to.remainingRounds != wantRounds {
		t.Fatalf("remainingRounds = %d, want %d", to.remainingRounds, wantRounds)
	}
	if to.bucket != &w.buckets[want&w.mask] {
		t.Fatal("timeout placed in wrong bucket")
	}
}

// TestPlacementRelativeToNow pins the deadline-to-tick mapping: placement
// anchors to the wall clock at placement time (not the wheel's start), so
// prior clock adjustments and tick-loop backlog cannot skew the mapping.
func TestPlacementRelativeToNow(t *testing.T) {
	w, err := New(WithTickDuration(10*time.Millisecond), WithWheelSize(64))
	if err != nil {
		t.Fatal(err)
	}
	const now = int64(5_000_000_000) // arbitrary wall-clock instant
	cases := []struct {
		name      string
		delay     time.Duration
		tick      int64
		wantTicks int64
	}{
		{"due in 25ms rounds up", 25 * time.Millisecond, 100, 103},
		{"due exactly on an edge", 30 * time.Millisecond, 100, 103},
		{"due now clamps to current tick", 0, 100, 100},
		{"overdue clamps to current tick", -time.Hour, 100, 100},
		{"long horizon uses rounds", 10 * 640 * time.Millisecond, 7, 7 + 640},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			to := &Timeout{wheel: w}
			to.deadline.Store(now + int64(tc.delay))
			w.place(to, tc.tick, now)
			if to.deadlineTicks != tc.wantTicks {
				t.Fatalf("deadlineTicks = %d, want %d", to.deadlineTicks, tc.wantTicks)
			}
			if wantRounds := (tc.wantTicks - tc.tick) / 64; to.remainingRounds != wantRounds {
				t.Fatalf("remainingRounds = %d, want %d", to.remainingRounds, wantRounds)
			}
		})
	}
}

// TestStopReleasesTimers pins that shutdown drops the wheel's references
// to unfired timeouts so they don't stay reachable through a stopped
// (unrestartable) Wheel.
func TestStopReleasesTimers(t *testing.T) {
	w, err := New(WithTickDuration(5 * time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	w.Start()
	for i := 0; i < 100; i++ {
		if _, err := w.ScheduleAfter(time.Hour, func() {}); err != nil {
			t.Fatal(err)
		}
	}
	// Let at least one tick place the pending timeouts into buckets.
	waitFor(t, 2*time.Second, func() bool { return w.Stats().CurrentTick > 0 })
	if err := w.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if w.pendingHead.Load() != nil {
		t.Fatal("pending stack not released after Stop")
	}
	for i := range w.buckets {
		if w.buckets[i].head != nil {
			t.Fatalf("bucket %d still holds timeouts after Stop", i)
		}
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
	// Expired counts hand-off to the executor, not task completion, so
	// give in-flight batches time to run before comparing.
	waitFor(t, 10*time.Second, func() bool { return fired.Load() == w.Stats().Expired })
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

// TestScheduleStopRace races schedulers against Stop: a Schedule that
// lands after Stop's cleanup must either report ErrStopped or (if the
// final tick fired it) succeed — and never pin a timeout on the stopped
// wheel's pending stack.
func TestScheduleStopRace(t *testing.T) {
	for round := 0; round < 25; round++ {
		w, err := New(WithTickDuration(time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		w.Start()
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 200; j++ {
					if _, err := w.ScheduleAfter(time.Hour, func() {}); errors.Is(err, ErrStopped) {
						return
					}
				}
			}()
		}
		if err := w.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		wg.Wait()
		if w.pendingHead.Load() != nil {
			t.Fatal("timeout pinned on a stopped wheel's pending stack")
		}
	}
}

// TestScheduleEveryStopRace is the periodic counterpart of
// TestScheduleStopRace: a ScheduleEvery that returns ErrStopped must never
// have fired — unlike one-shots, periodic occurrences have no terminal
// state, so this exercises the CAS-arbitrated occurrence commit and the
// advanced-deadline "already fired" disambiguation.
func TestScheduleEveryStopRace(t *testing.T) {
	type rec struct {
		fired atomic.Bool
	}
	for round := 0; round < 25; round++ {
		w, err := New(WithTickDuration(time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		w.Start()
		var mu sync.Mutex
		var rejected []*rec // schedules that returned ErrStopped
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 100; j++ {
					r := &rec{}
					// Zero delay: due on the very next tick, maximizing
					// overlap with the final tick during Stop.
					_, err := w.ScheduleEvery(0, time.Millisecond, func() { r.fired.Store(true) })
					if errors.Is(err, ErrStopped) {
						mu.Lock()
						rejected = append(rejected, r)
						mu.Unlock()
						return
					}
				}
			}()
		}
		if err := w.Stop(context.Background()); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		wg.Wait()
		// Stop returned => executor drained; nothing can fire anymore.
		mu.Lock()
		for _, r := range rejected {
			if r.fired.Load() {
				mu.Unlock()
				t.Fatal("periodic task fired although ScheduleEvery returned ErrStopped")
			}
		}
		mu.Unlock()
		if w.pendingHead.Load() != nil {
			t.Fatal("timeout pinned on a stopped wheel's pending stack")
		}
	}
}

// TestStopInterruptsTickWait pins that Stop does not have to wait out a
// long tick: the built-in wait strategies are cancellable, so shutdown of
// a wheel with a multi-second tick completes promptly.
func TestStopInterruptsTickWait(t *testing.T) {
	w, err := New(WithTickDuration(30 * time.Second))
	if err != nil {
		t.Fatal(err)
	}
	w.Start()
	time.Sleep(20 * time.Millisecond) // let the tick loop enter its wait
	begin := time.Now()
	if err := w.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if took := time.Since(begin); took > 2*time.Second {
		t.Fatalf("Stop took %v; the tick wait was not interrupted", took)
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
