package wheel

import (
	"runtime"
	"time"
)

// WaitStrategy controls how the tick-tock loop waits for the next tick
// edge. WaitUntil receives an absolute deadline computed from the wheel's
// start time (start + tick*tickDuration), never a relative duration: a
// tick that fires late is followed by a shorter wait, so lateness never
// accumulates into drift. This is the jitter correction described in
// SPEC.md §6.2.
type WaitStrategy interface {
	// WaitUntil blocks until now() >= deadline. Implementations must use
	// the supplied clock so tests can inject time.
	WaitUntil(now func() time.Time, deadline time.Time)
}

// Sleep returns the default strategy: time.Sleep the remaining interval,
// re-checking in slices to absorb sleep overshoot on loaded machines.
func Sleep() WaitStrategy { return sleepWait{} }

type sleepWait struct{}

func (sleepWait) WaitUntil(now func() time.Time, deadline time.Time) {
	for {
		remaining := deadline.Sub(now())
		if remaining <= 0 {
			return
		}
		// Sleep most of the way, then re-check; avoids overshooting the
		// edge by a full scheduler quantum when remaining is large.
		if remaining > 2*time.Millisecond {
			time.Sleep(remaining - time.Millisecond)
		} else {
			time.Sleep(remaining)
		}
	}
}

// Yield returns a strategy that spins on runtime.Gosched. Lower latency
// than Sleep at the cost of scheduler pressure.
func Yield() WaitStrategy { return yieldWait{} }

type yieldWait struct{}

func (yieldWait) WaitUntil(now func() time.Time, deadline time.Time) {
	for now().Before(deadline) {
		runtime.Gosched()
	}
}

// BusySpin returns a strategy that spins in a tight loop. Lowest latency;
// dedicates a core to the tick loop.
func BusySpin() WaitStrategy { return busySpinWait{} }

type busySpinWait struct{}

func (busySpinWait) WaitUntil(now func() time.Time, deadline time.Time) {
	for now().Before(deadline) { //nolint:revive // intentional busy loop
	}
}
