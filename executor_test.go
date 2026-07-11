package wheel

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// TestBackpressureDeliversAll pins the executor's no-shedding guarantee:
// with a tiny queue and a blocked worker, the tick loop must stall rather
// than drop batches, and every due event must eventually be delivered.
func TestBackpressureDeliversAll(t *testing.T) {
	const n = 200
	release := make(chan struct{})
	var delivered atomic.Int64
	w, err := New(
		WithTickDuration(5*time.Millisecond),
		WithWorkers(1),
		WithQueueCapacity(1),
		WithBatchSize(8),
		WithBatchHandler(func(batch []*Timeout) {
			<-release // hold the single worker until the test releases it
			delivered.Add(int64(len(batch)))
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	w.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = w.Stop(ctx)
	})

	at := time.Now().Add(20 * time.Millisecond)
	for i := 0; i < n; i++ {
		if _, err := w.ScheduleBatchAt(at, i); err != nil {
			t.Fatal(err)
		}
	}
	// Worker blocked, queue full, tick loop stalled: nothing delivered yet.
	time.Sleep(150 * time.Millisecond)
	if got := delivered.Load(); got != 0 {
		t.Fatalf("delivered %d batches while worker was blocked", got)
	}
	close(release)
	waitFor(t, 10*time.Second, func() bool { return delivered.Load() == n })
}

// TestStopContextTimeout verifies Stop honors its context bound when the
// executor cannot drain (a handler is stuck), instead of hanging forever.
func TestStopContextTimeout(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	w, err := New(
		WithTickDuration(5*time.Millisecond),
		WithWorkers(1),
		WithBatchHandler(func(batch []*Timeout) {
			close(started)
			<-release
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	w.Start()
	if _, err := w.ScheduleBatchAfter(10*time.Millisecond, "stuck"); err != nil {
		t.Fatal(err)
	}
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := w.Stop(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop = %v, want context.DeadlineExceeded", err)
	}

	// A second Stop must wait for the FULL drain (not just tick-loop
	// exit): released here, it must block until the stuck handler
	// finishes, then return nil.
	var handlerDone atomic.Bool
	go func() {
		time.Sleep(50 * time.Millisecond)
		handlerDone.Store(true)
		close(release)
	}()
	if err := w.Stop(context.Background()); err != nil {
		t.Fatalf("second Stop = %v, want nil after drain", err)
	}
	if !handlerDone.Load() {
		t.Fatal("second Stop returned before the executor drained")
	}
}

// TestCustomHandlerPanicIsolated mirrors TestPanicRecovered for custom
// batch handlers: one panicking batch must be counted, and the worker must
// survive to process later batches.
func TestCustomHandlerPanicIsolated(t *testing.T) {
	var good atomic.Int64
	w := newTestWheel(t,
		WithWorkers(1),
		WithBatchHandler(func(batch []*Timeout) {
			for _, to := range batch {
				if to.Payload() == "bad" {
					panic("boom")
				}
			}
			good.Add(int64(len(batch)))
		}),
	)
	if _, err := w.ScheduleBatchAfter(10*time.Millisecond, "bad"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool { return w.Stats().Panics == 1 })
	if _, err := w.ScheduleBatchAfter(10*time.Millisecond, "ok"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool { return good.Load() == 1 })
}
