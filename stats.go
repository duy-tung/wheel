package wheel

import (
	"sync/atomic"
	"time"
)

type atomicCounter = atomic.Int64

// Stats is a snapshot of wheel counters, the library's answer to the
// talk's "admin-api for debugging".
type Stats struct {
	Scheduled   int64         // timeouts accepted by Schedule*
	Expired     int64         // timeouts handed to the executor
	Cancelled   int64         // timeouts cancelled before firing
	Pending     int64         // scheduled but not yet expired/cancelled
	Panics      int64         // recovered panics in tasks/handlers
	CurrentTick int64         // last completed tick
	MaxLag      time.Duration // worst observed distance behind the ideal tick edge
}

type stats struct {
	scheduled atomicCounter
	expired   atomicCounter // fires, including each periodic re-fire
	cancelled atomicCounter
	completed atomicCounter // one-shot timeouts that fired (terminal)
	panics    atomicCounter
	maxLagNs  atomicCounter
}

func (s *stats) observeLag(lag time.Duration) {
	ns := int64(lag)
	for {
		cur := s.maxLagNs.Load()
		if ns <= cur || s.maxLagNs.CompareAndSwap(cur, ns) {
			return
		}
	}
}

func (s *stats) snapshot(currentTick int64) Stats {
	scheduled := s.scheduled.Load()
	cancelled := s.cancelled.Load()
	completed := s.completed.Load()
	// Pending is derived rather than maintained: a timeout leaves the
	// pending population only by cancellation or by a terminal (one-shot)
	// fire; periodic timeouts stay pending until cancelled. Deriving it
	// saves a contended atomic on every schedule, cancel, and expiry. The
	// three loads are not one atomic snapshot, so clamp transient
	// negatives.
	pending := scheduled - cancelled - completed
	if pending < 0 {
		pending = 0
	}
	return Stats{
		Scheduled:   scheduled,
		Expired:     s.expired.Load(),
		Cancelled:   cancelled,
		Pending:     pending,
		Panics:      s.panics.Load(),
		CurrentTick: currentTick,
		MaxLag:      time.Duration(s.maxLagNs.Load()),
	}
}
