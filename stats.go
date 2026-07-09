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
	expired   atomicCounter
	cancelled atomicCounter
	pending   atomicCounter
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
	return Stats{
		Scheduled:   s.scheduled.Load(),
		Expired:     s.expired.Load(),
		Cancelled:   s.cancelled.Load(),
		Pending:     s.pending.Load(),
		Panics:      s.panics.Load(),
		CurrentTick: currentTick,
		MaxLag:      time.Duration(s.maxLagNs.Load()),
	}
}
