package wheel

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestDeadlineAccessor(t *testing.T) {
	w := newTestWheel(t)
	before := time.Now()
	to, err := w.ScheduleAfter(500*time.Millisecond, func() {})
	if err != nil {
		t.Fatal(err)
	}
	d := to.Deadline()
	if d.Before(before.Add(450*time.Millisecond)) || d.After(before.Add(650*time.Millisecond)) {
		t.Fatalf("Deadline() = %v, want ~%v", d, before.Add(500*time.Millisecond))
	}
}

// TestPeriodicDeadlineAdvancesByPeriod verifies fixed-rate semantics: each
// re-arm moves the deadline by exactly one period from the previous
// deadline (not from the fire time), so slow ticks don't stretch the
// schedule.
func TestPeriodicDeadlineAdvancesByPeriod(t *testing.T) {
	const period = 50 * time.Millisecond
	w := newTestWheel(t)
	var fires atomic.Int64
	to, err := w.ScheduleEvery(100*time.Millisecond, period, func() { fires.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	initial := to.Deadline() // read before the first fire (100ms away)
	waitFor(t, 3*time.Second, func() bool { return fires.Load() >= 3 })
	advanced := to.Deadline().Sub(initial)
	if advanced <= 0 || advanced%period != 0 {
		t.Fatalf("deadline advanced by %v, want a positive multiple of %v", advanced, period)
	}
}

// TestPeriodicFasterThanTick pins the documented clamp: a period shorter
// than one tick fires every tick instead of looping within a tick.
func TestPeriodicFasterThanTick(t *testing.T) {
	const tick = 10 * time.Millisecond
	w := newTestWheel(t, WithTickDuration(tick))
	var fires atomic.Int64
	start := time.Now()
	if _, err := w.ScheduleEvery(tick, time.Nanosecond, func() { fires.Add(1) }); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool { return fires.Load() >= 10 })
	// 10+ fires must have taken at least ~10 ticks of wall time; a
	// within-tick loop would finish instantly.
	if elapsed := time.Since(start); elapsed < 8*tick {
		t.Fatalf("10 fires in %v: period was not clamped to the tick", elapsed)
	}
}

// TestCancelDuringPeriodicCommit deterministically exercises Cancel
// against the tick goroutine's occurrence-commit marker: with the state
// held at Expired (as expireTick does mid-commit), Cancel must spin, and
// once the state is restored to Pending it must win and return true.
func TestCancelDuringPeriodicCommit(t *testing.T) {
	w := newTestWheel(t)
	to, err := w.ScheduleEvery(time.Hour, time.Hour, func() {})
	if err != nil {
		t.Fatal(err)
	}
	if !to.state.CompareAndSwap(int32(Pending), int32(Expired)) {
		t.Fatal("could not install the commit marker")
	}
	done := make(chan bool, 1)
	go func() { done <- to.Cancel() }()
	time.Sleep(20 * time.Millisecond) // let Cancel enter its spin
	to.state.Store(int32(Pending))    // restore, as expireTick does
	select {
	case got := <-done:
		if !got {
			t.Fatal("Cancel returned false for a live periodic timeout")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Cancel did not return after the commit marker was restored")
	}
	if got := to.State(); got != Cancelled {
		t.Fatalf("state = %v, want cancelled", got)
	}
}

// TestCancelAlwaysStopsLivePeriodic stress-lands Cancel calls at varying
// offsets around per-tick occurrence commits: Cancel on a live periodic
// timeout must never spuriously return false (the failed-CAS/stale-load
// TOCTOU this pins would surface as a false return).
func TestCancelAlwaysStopsLivePeriodic(t *testing.T) {
	w := newTestWheel(t, WithTickDuration(time.Millisecond))
	for round := 0; round < 200; round++ {
		to, err := w.ScheduleEvery(0, time.Nanosecond, func() {}) // commits every tick
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(500*time.Microsecond + time.Duration(round%40)*25*time.Microsecond)
		if !to.Cancel() {
			t.Fatalf("round %d: Cancel returned false for a live periodic timeout", round)
		}
	}
}

// TestCancelledPeriodicBacklogMayRun pins the documented contract: a
// successful Cancel prevents new occurrence commits, but ALL occurrences
// already committed to executor batches may still run — more than one
// under backlog.
func TestCancelledPeriodicBacklogMayRun(t *testing.T) {
	release := make(chan struct{})
	var fires atomic.Int64
	w := newTestWheel(t,
		WithTickDuration(2*time.Millisecond),
		WithWorkers(1),
		WithBatchSize(1), // one occurrence per batch
		WithQueueCapacity(16),
	)
	to, err := w.ScheduleEvery(0, time.Nanosecond, func() {
		<-release // the first occurrence blocks the only worker
		fires.Add(1)
	})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond) // let several occurrences commit and queue
	if !to.Cancel() {
		t.Fatal("Cancel returned false for a live periodic timeout")
	}
	close(release)
	// Every committed occurrence runs — after Cancel — and then commits stop.
	waitFor(t, 5*time.Second, func() bool {
		s := w.Stats()
		return s.Expired >= 2 && fires.Load() == s.Expired
	})
	if fires.Load() < 2 {
		t.Fatalf("fires = %d, want >= 2 queued occurrences running post-cancel", fires.Load())
	}
	committed := w.Stats().Expired
	time.Sleep(50 * time.Millisecond)
	if got := w.Stats().Expired; got != committed {
		t.Fatalf("commits continued after Cancel: %d -> %d", committed, got)
	}
}

func TestStateString(t *testing.T) {
	cases := map[State]string{
		Pending:   "pending",
		Expired:   "expired",
		Cancelled: "cancelled",
		State(99): "unknown",
	}
	for s, want := range cases {
		if got := s.String(); got != want {
			t.Fatalf("State(%d).String() = %q, want %q", s, got, want)
		}
	}
}
