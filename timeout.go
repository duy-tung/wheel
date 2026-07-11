package wheel

import (
	"runtime"
	"sync/atomic"
	"time"
)

// State is the lifecycle state of a Timeout.
type State int32

const (
	// Pending means the timeout is scheduled and has not fired.
	Pending State = iota
	// Expired means the timeout fired (was handed to the executor).
	Expired
	// Cancelled means Cancel won the race before the timeout fired.
	Cancelled
)

func (s State) String() string {
	switch s {
	case Pending:
		return "pending"
	case Expired:
		return "expired"
	case Cancelled:
		return "cancelled"
	default:
		return "unknown"
	}
}

// Timeout is the handle for one scheduled event. All tick arithmetic is
// int64: the Java library the original system adopted overflowed 32-bit
// ints on long horizons and had to be patched from int to long (SPEC.md
// §3.1); this implementation bakes that fix in.
type Timeout struct {
	wheel *Wheel

	task     func()
	payload  any          // opaque data for custom BatchHandlers
	deadline atomic.Int64 // absolute due time, unix nanos; atomic because
	// the tick goroutine advances it on periodic re-arm while any
	// goroutine may call Deadline.
	period time.Duration // 0 = one-shot, >0 = fixed-rate re-arm

	// Owned by the tick goroutine once the timeout is placed in a bucket.
	deadlineTicks   int64
	remainingRounds int64
	prev, next      *Timeout // intrusive doubly-linked bucket list
	bucket          *bucket

	state atomic.Int32
}

// State reports the current lifecycle state. Periodic timeouts stay
// Pending across occurrences until cancelled, but may transiently read
// Expired for the few instructions in which the tick goroutine commits an
// occurrence to the executor.
func (t *Timeout) State() State { return State(t.state.Load()) }

// Deadline returns the absolute time the timeout is due. For periodic
// timeouts it is the next occurrence at the moment of the call.
func (t *Timeout) Deadline() time.Time { return time.Unix(0, t.deadline.Load()) }

// Payload returns the value passed to ScheduleBatch*, or nil for
// task-style timeouts. Custom BatchHandlers read it to build batched
// writes (e.g. one multi-row UPDATE from a batch of due deals).
func (t *Timeout) Payload() any { return t.payload }

// Run executes the timeout's task, if any. Intended for custom
// BatchHandlers that receive a mix of task-style and payload-style
// timeouts. Panics propagate to the caller (the executor recovers and
// counts them when Run is called from a handler).
func (t *Timeout) Run() {
	if t.task != nil {
		t.task()
	}
}

// Cancel marks the timeout cancelled. It is O(1), idempotent, and safe
// from any goroutine. It returns true if this call transitioned the
// timeout from Pending; false if it had already expired or been cancelled.
// The bucket node is unlinked (and memory reclaimed) when its bucket next
// expires — the classic hashed-wheel trade-off.
//
// For periodic timeouts, a successful Cancel prevents any NEW occurrence
// from being committed to the executor; occurrences already committed may
// still run — under executor backlog more than one can be outstanding.
// Cancel spins through the few-instruction window in which the tick
// goroutine commits an occurrence (state transiently Expired), so it
// always succeeds in stopping a live periodic timeout. The loop branches
// on a freshly loaded state each iteration: a failed CAS re-inspects
// rather than concluding, so a commit/restore interleaved between load
// and CAS cannot make Cancel spuriously return false.
func (t *Timeout) Cancel() bool {
	for {
		switch State(t.state.Load()) {
		case Pending:
			if t.state.CompareAndSwap(int32(Pending), int32(Cancelled)) {
				t.wheel.stats.cancelled.Add(1)
				return true
			}
			// State changed between the load and the CAS; re-inspect.
		case Expired:
			if t.period == 0 {
				return false // one-shot: terminal
			}
			runtime.Gosched() // periodic mid-commit; restored immediately
		default: // Cancelled
			return false
		}
	}
}

// expire transitions Pending -> Expired. Called only by the tick goroutine.
func (t *Timeout) expire() bool {
	return t.state.CompareAndSwap(int32(Pending), int32(Expired))
}

// bucket is an intrusive doubly-linked list of timeouts sharing the same
// wheel slot. Intrusive links give O(1) unlink with zero per-tick
// allocation.
type bucket struct {
	head, tail *Timeout
}

func (b *bucket) add(t *Timeout) {
	t.bucket = b
	if b.tail == nil {
		b.head, b.tail = t, t
		return
	}
	t.prev = b.tail
	b.tail.next = t
	b.tail = t
}

func (b *bucket) remove(t *Timeout) {
	if t.prev != nil {
		t.prev.next = t.next
	} else {
		b.head = t.next
	}
	if t.next != nil {
		t.next.prev = t.prev
	} else {
		b.tail = t.prev
	}
	t.prev, t.next, t.bucket = nil, nil, nil
}
