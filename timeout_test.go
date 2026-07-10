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
