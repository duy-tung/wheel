// Package wheel implements a hashed timing wheel scheduler designed for
// millions of concurrently scheduled events, following the design in
// SPEC.md (after Varghese & Lauck, "Hashed and Hierarchical Timing
// Wheels", SOSP '87).
//
// Scheduling and cancellation are O(1). A single tick-tock goroutine
// advances the wheel on jitter-corrected tick edges, gathers every event
// due at a tick into batches, and hands the batches to a worker pool — the
// hook that turns per-event work into batched work (e.g. one multi-row
// database update per tick instead of one update per deal).
package wheel

import (
	"context"
	"runtime"
	"sync/atomic"
	"time"
)

type wheelState = int32

const (
	stateNew wheelState = iota
	stateStarted
	stateStopped
)

// Wheel is a hashed timing wheel. Create with New, then Start. All methods
// are safe for concurrent use.
type Wheel struct {
	cfg  config
	mask int64 // wheelSize - 1

	// startTime keeps Go's monotonic clock reading, so tick pacing is
	// immune to wall-clock jumps; deadline-to-tick mapping happens at
	// placement time against the current wall clock instead (see place).
	// All tick math is int64 (SPEC.md §3.1).
	startTime time.Time
	tickNanos int64

	buckets     []bucket
	currentTick atomic.Int64

	// pendingHead is a Treiber stack of newly scheduled (and re-armed)
	// timeouts threaded through Timeout.next, which is unused until the
	// timeout is placed in a bucket. Multi-producer push, single consumer
	// (the tick goroutine): no lock, no slice growth on the hot path.
	pendingHead atomic.Pointer[Timeout]

	exec  *executor
	stats stats

	// waitCancellable is cfg.waitStrategy's optional cancellable form,
	// resolved once at construction; nil if the strategy doesn't support
	// interruption.
	waitCancellable CancellableWaitStrategy

	state   atomic.Int32
	stopCh  chan struct{}
	done    chan struct{} // closed when the tick loop exits
	drained chan struct{} // closed when the executor has fully drained
}

// New creates a wheel with the given options. Call Start before scheduling.
func New(opts ...Option) (*Wheel, error) {
	cfg, err := newConfig(opts...)
	if err != nil {
		return nil, err
	}
	w := &Wheel{
		cfg:       cfg,
		mask:      cfg.wheelSize - 1,
		tickNanos: int64(cfg.tickDuration),
		buckets:   make([]bucket, cfg.wheelSize),
		stopCh:    make(chan struct{}),
		done:      make(chan struct{}),
		drained:   make(chan struct{}),
	}
	w.waitCancellable, _ = cfg.waitStrategy.(CancellableWaitStrategy)
	handler := cfg.batchHandler
	if handler == nil {
		handler = defaultHandler(&w.stats.panics)
	}
	w.exec = newExecutor(cfg.workers, cfg.queueCapacity, cfg.batchSize, handler, &w.stats.panics)
	return w, nil
}

// Start launches the tick-tock goroutine. It is a no-op after the first
// call.
func (w *Wheel) Start() {
	if !w.state.CompareAndSwap(stateNew, stateStarted) {
		return
	}
	w.startTime = w.cfg.clock()
	go w.run()
}

// Stop halts ticking, rejects further scheduling, and drains the executor.
// Pending (unfired) timeouts are left un-run; their count remains visible
// in Stats, and their memory is released once the drain completes. The
// context bounds how long Stop waits for in-flight batches. Every Stop
// call — including concurrent and repeated ones — waits for the full
// drain, not just tick-loop exit.
//
// Do not call Stop with an unbounded context from inside a task or
// BatchHandler: the worker running the handler cannot exit while the
// handler waits for it, so the drain would deadlock. Use a context with a
// deadline there.
func (w *Wheel) Stop(ctx context.Context) error {
	if w.state.CompareAndSwap(stateNew, stateStopped) {
		close(w.done)
		w.exec.close()
		close(w.drained)
		return nil
	}
	if w.state.CompareAndSwap(stateStarted, stateStopped) {
		close(w.stopCh)
		go func() {
			<-w.done // tick loop exited; nothing submits anymore
			w.exec.close()
			w.releaseTimers()
			close(w.drained)
		}()
	}
	select {
	case <-w.drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// releaseTimers drops the wheel's references to unfired timeouts after
// shutdown so they can be collected even while the stopped Wheel itself
// stays referenced. Safe only once the tick loop has exited: buckets and
// the pending stack are single-consumer structures owned by it, and
// Cancel touches only the state word and stats.
func (w *Wheel) releaseTimers() {
	w.pendingHead.Store(nil)
	for i := range w.buckets {
		w.buckets[i] = bucket{}
	}
}

// ScheduleAt schedules task to run at the absolute time at. Times in the
// past fire on the next tick. O(1).
func (w *Wheel) ScheduleAt(at time.Time, task func()) (*Timeout, error) {
	if task == nil {
		return nil, ErrNilTask
	}
	return w.schedule(at, 0, task, nil)
}

// ScheduleAfter schedules task to run after delay. O(1).
func (w *Wheel) ScheduleAfter(delay time.Duration, task func()) (*Timeout, error) {
	if task == nil {
		return nil, ErrNilTask
	}
	return w.schedule(w.cfg.clock().Add(delay), 0, task, nil)
}

// ScheduleBatchAt schedules a payload-only timeout: when due, it is
// delivered to the wheel's custom BatchHandler (required — see
// WithBatchHandler) together with everything else due at that tick, so the
// handler can apply the whole batch at once (e.g. one multi-row database
// update). The handler reads the value back with Timeout.Payload.
func (w *Wheel) ScheduleBatchAt(at time.Time, payload any) (*Timeout, error) {
	if w.cfg.batchHandler == nil {
		return nil, ErrNoBatchHandler
	}
	t, err := w.schedule(at, 0, nil, payload)
	return t, err
}

// ScheduleBatchAfter is ScheduleBatchAt with a relative delay.
func (w *Wheel) ScheduleBatchAfter(delay time.Duration, payload any) (*Timeout, error) {
	return w.ScheduleBatchAt(w.cfg.clock().Add(delay), payload)
}

// ScheduleEvery schedules task to first run after delay and then at a
// fixed rate every period. Period must be positive; periods shorter than
// one tick effectively fire every tick. The returned Timeout stays Pending
// until cancelled.
func (w *Wheel) ScheduleEvery(delay, period time.Duration, task func()) (*Timeout, error) {
	if period <= 0 {
		return nil, ErrInvalidPeriod
	}
	if task == nil {
		return nil, ErrNilTask
	}
	return w.schedule(w.cfg.clock().Add(delay), period, task, nil)
}

func (w *Wheel) schedule(at time.Time, period time.Duration, task func(), payload any) (*Timeout, error) {
	switch w.state.Load() {
	case stateNew:
		return nil, ErrNotStarted
	case stateStopped:
		return nil, ErrStopped
	}
	t := &Timeout{wheel: w, task: task, payload: payload, period: period}
	deadlineNanos := at.UnixNano()
	t.deadline.Store(deadlineNanos)
	w.pushPending(t)
	// Re-check state AFTER the push to close the race with Stop: without
	// this, a push landing after Stop's releaseTimers would pin the
	// timeout on a dead wheel's stack forever while reporting success.
	// Seq-cst atomics give the dichotomy: if this load sees the running
	// state, the push is ordered before Stop's cleanup sweep (which will
	// collect it); if it sees stopped, we clean up ourselves.
	if w.state.Load() == stateStopped {
		// Branch on a freshly loaded state each iteration (as Cancel
		// does): a failed CAS means the state changed and must be
		// re-inspected, never that we can conclude — otherwise a periodic
		// commit/restore interleaving could return success with a handle
		// that was meant to be cancelled.
	cleanup:
		for {
			switch State(t.state.Load()) {
			case Pending:
				if !t.state.CompareAndSwap(int32(Pending), int32(Cancelled)) {
					continue // state changed under us; re-inspect
				}
				if t.period > 0 && t.deadline.Load() != deadlineNanos {
					// The final tick already committed an occurrence (the
					// deadline only moves on commit, and our Cancelled
					// state blocks further ones): report success with the
					// now-cancelled handle, like a fired one-shot.
					w.stats.cancelled.Add(1)
					break cleanup
				}
				// Never fired and now cancelled: a concurrent final tick
				// can't fire it either. Sweep the orphaned stack.
				w.pendingHead.Swap(nil)
				return nil, ErrStopped
			case Expired:
				if t.period == 0 {
					break cleanup // one-shot already fired: report success
				}
				// Mid-commit on the final tick; the marker is restored
				// within a few instructions.
				runtime.Gosched()
			default: // Cancelled: unreachable — we hold the only handle
				break cleanup
			}
		}
	}
	w.stats.scheduled.Add(1)
	return t, nil
}

// pushPending publishes a timeout to the tick goroutine. The CAS is the
// happens-before edge covering the plain t.next write.
func (w *Wheel) pushPending(t *Timeout) {
	for {
		head := w.pendingHead.Load()
		t.next = head
		if w.pendingHead.CompareAndSwap(head, t) {
			return
		}
	}
}

// Stats returns a snapshot of counters (the "admin API" surface).
func (w *Wheel) Stats() Stats {
	return w.stats.snapshot(w.currentTick.Load())
}

// run is the tick-tock loop: one iteration per tick edge. Tick edges are
// absolute (startTime + tick*tickDuration), so a late tick shortens the
// next wait instead of drifting — the jitter correction from SPEC.md §6.2.
// startTime retains its monotonic reading, so pacing is immune to
// wall-clock jumps.
func (w *Wheel) run() {
	defer close(w.done)
	for {
		tick := w.currentTick.Load() + 1
		edge := w.startTime.Add(time.Duration(tick * w.tickNanos))
		if w.waitCancellable != nil {
			w.waitCancellable.WaitUntilCancellable(w.cfg.clock, edge, w.stopCh)
		} else {
			w.cfg.waitStrategy.WaitUntil(w.cfg.clock, edge)
		}
		select {
		case <-w.stopCh:
			return
		default:
		}
		w.placePending(tick)
		w.expireTick(tick)
		w.currentTick.Store(tick)
		w.stats.observeLag(w.cfg.clock().Sub(edge))
	}
}

// placePending moves newly scheduled timeouts into their buckets. It runs
// at the start of tick processing, before the tick's bucket expires, so a
// timeout due now still fires this tick. The stack pops LIFO, so the
// chain is reversed first to preserve scheduling order within a tick.
func (w *Wheel) placePending(tick int64) {
	var rev *Timeout
	for t := w.pendingHead.Swap(nil); t != nil; {
		next := t.next
		t.next = rev
		rev = t
		t = next
	}
	if rev == nil {
		return
	}
	nowNanos := w.cfg.clock().UnixNano() // one wall-clock sample per tick
	for t := rev; t != nil; {
		next := t.next
		t.next = nil // bucket.add requires a clean node
		if t.State() == Pending {
			w.place(t, tick, nowNanos)
		}
		t = next
	}
}

// place computes the timeout's slot from its remaining wall-clock delay at
// placement time: deadlineTicks = tick + ceil(delay/tickDuration), with
// past deadlines clamping to the current tick. Anchoring to now rather
// than the wheel's start time keeps deadline mapping correct across
// wall-clock adjustments that happened before placement, and lets a
// backlogged tick loop fire overdue timers immediately. rounds counts how
// many times the bucket is visited before it fires.
func (w *Wheel) place(t *Timeout, tick, nowNanos int64) {
	deadlineTicks := tick
	if delay := t.deadline.Load() - nowNanos; delay > 0 {
		deadlineTicks = tick + (delay+w.tickNanos-1)/w.tickNanos
	}
	t.deadlineTicks = deadlineTicks
	t.remainingRounds = (deadlineTicks - tick) / w.cfg.wheelSize
	w.buckets[deadlineTicks&w.mask].add(t)
}

// expireTick fires every due timeout in the tick's bucket, gathers them
// into batches of at most BatchSize, and submits the batches to the
// executor — the "gather all tasks into a list, then pass the list to the
// executor" step from the talk.
func (w *Wheel) expireTick(tick int64) {
	b := &w.buckets[tick&w.mask]
	var expiredN, completedN int64
	bp := w.exec.getBatch() // pooled, capacity BatchSize; submitted when full
	for t := b.head; t != nil; {
		next := t.next
		switch {
		case t.State() == Cancelled:
			b.remove(t) // reclaim cancelled nodes as their bucket comes due
		case t.remainingRounds > 0:
			t.remainingRounds--
		default:
			b.remove(t)
			if t.period > 0 {
				// Periodic: each occurrence is arbitrated by the same CAS
				// one-shots use, so a Cancel that lands first prevents the
				// fire. The state is restored to Pending as soon as the
				// occurrence is committed (deadline advanced + batched);
				// Cancel spins through that tiny Expired window. The
				// advanced deadline doubles as the "fired at least once"
				// marker the schedule-vs-Stop path needs.
				if !t.state.CompareAndSwap(int32(Pending), int32(Expired)) {
					break // cancelled since the top-of-loop check; drop
				}
				expiredN++
				t.deadline.Store(t.deadline.Load() + int64(t.period))
				*bp = append(*bp, t)
				t.state.Store(int32(Pending))
				w.pushPending(t)
				if len(*bp) == w.cfg.batchSize {
					w.exec.submit(bp)
					bp = w.exec.getBatch()
				}
			} else if t.expire() {
				expiredN++
				completedN++
				*bp = append(*bp, t)
				if len(*bp) == w.cfg.batchSize {
					w.exec.submit(bp)
					bp = w.exec.getBatch()
				}
			}
		}
		t = next
	}
	if len(*bp) > 0 {
		w.exec.submit(bp)
	} else {
		w.exec.putBatch(bp)
	}
	// Stats flush once per tick instead of once per timeout.
	if expiredN > 0 {
		w.stats.expired.Add(expiredN)
		w.stats.completed.Add(completedN)
	}
}
