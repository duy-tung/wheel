package wheel

import (
	"testing"
	"time"
)

// TestWaitStrategiesReachDeadline verifies the contract every strategy must
// honor: never return before the deadline, return promptly after it, and
// return immediately for deadlines already in the past.
func TestWaitStrategiesReachDeadline(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    WaitStrategy
	}{
		{"sleep", Sleep()},
		{"yield", Yield()},
		{"busyspin", BusySpin()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deadline := time.Now().Add(20 * time.Millisecond)
			tc.s.WaitUntil(time.Now, deadline)
			if now := time.Now(); now.Before(deadline) {
				t.Fatalf("returned %v before deadline", deadline.Sub(now))
			}
			if late := time.Since(deadline); late > 100*time.Millisecond {
				t.Fatalf("returned %v after deadline", late)
			}

			start := time.Now()
			tc.s.WaitUntil(time.Now, start.Add(-time.Second))
			if took := time.Since(start); took > 10*time.Millisecond {
				t.Fatalf("past deadline took %v, want immediate return", took)
			}
		})
	}
}

// TestWaitStrategiesUseInjectedClock verifies strategies consult the
// supplied clock rather than the wall clock, which is what makes the tick
// loop's jitter correction testable and deterministic.
func TestWaitStrategiesUseInjectedClock(t *testing.T) {
	base := time.Unix(1000, 0)
	for _, tc := range []struct {
		name string
		s    WaitStrategy
	}{
		{"yield", Yield()},
		{"busyspin", BusySpin()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A fake clock that jumps past the deadline after a few reads:
			// the strategy must return based on it, not on real time.
			reads := 0
			clock := func() time.Time {
				reads++
				if reads > 3 {
					return base.Add(time.Hour)
				}
				return base
			}
			done := make(chan struct{})
			go func() {
				tc.s.WaitUntil(clock, base.Add(time.Minute))
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("strategy ignored the injected clock")
			}
		})
	}
}
