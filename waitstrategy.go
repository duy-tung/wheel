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

// CancellableWaitStrategy is an optional extension: WaitUntilCancellable
// additionally returns (possibly early) once cancel is closed. The tick
// loop uses it when available so Stop interrupts a wait mid-tick instead
// of waiting out a potentially long tick duration. All built-in strategies
// implement it; custom strategies should too if fast shutdown matters.
type CancellableWaitStrategy interface {
	WaitStrategy
	WaitUntilCancellable(now func() time.Time, deadline time.Time, cancel <-chan struct{})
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

func (sleepWait) WaitUntilCancellable(now func() time.Time, deadline time.Time, cancel <-chan struct{}) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		remaining := deadline.Sub(now())
		if remaining <= 0 {
			return
		}
		if remaining > 2*time.Millisecond {
			remaining -= time.Millisecond
		}
		timer.Reset(remaining)
		select {
		case <-cancel:
			return
		case <-timer.C:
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

func (yieldWait) WaitUntilCancellable(now func() time.Time, deadline time.Time, cancel <-chan struct{}) {
	for now().Before(deadline) {
		select {
		case <-cancel:
			return
		default:
		}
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

func (busySpinWait) WaitUntilCancellable(now func() time.Time, deadline time.Time, cancel <-chan struct{}) {
	for now().Before(deadline) {
		select {
		case <-cancel:
			return
		default:
		}
	}
}
