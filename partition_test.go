package wheel

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestPartitioned(t *testing.T, n int, opts ...Option) *Partitioned {
	t.Helper()
	base := []Option{WithTickDuration(5 * time.Millisecond), WithWheelSize(64)}
	p, err := NewPartitioned(n, append(base, opts...)...)
	if err != nil {
		t.Fatalf("NewPartitioned: %v", err)
	}
	p.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = p.Stop(ctx)
	})
	return p
}

func TestPartitionedValidation(t *testing.T) {
	if _, err := NewPartitioned(0); err == nil {
		t.Fatal("expected error for 0 partitions")
	}
	if _, err := NewPartitioned(2, WithWheelSize(3)); err == nil {
		t.Fatal("expected option error to propagate")
	}
}

func TestPartitionedStableRouting(t *testing.T) {
	p := newTestPartitioned(t, 4)
	for _, key := range []string{"deal-1", "deal-2", "deal-42", ""} {
		first := p.Wheel(key)
		for i := 0; i < 10; i++ {
			if p.Wheel(key) != first {
				t.Fatalf("key %q routed to different partitions", key)
			}
		}
	}
}

func TestPartitionedSpreadsAndFires(t *testing.T) {
	p := newTestPartitioned(t, 4)
	var fired atomic.Int64
	const n = 400
	for i := 0; i < n; i++ {
		key := string(rune('a'+i%26)) + string(rune('0'+i%10))
		if _, err := p.ScheduleAfterKey(key, 20*time.Millisecond, func() { fired.Add(1) }); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 5*time.Second, func() bool { return fired.Load() == n })

	used := 0
	for _, s := range p.Stats() {
		if s.Scheduled > 0 {
			used++
		}
	}
	if used < 2 {
		t.Fatalf("keys hashed to %d partition(s), want spread across >= 2", used)
	}
}

func TestPartitionedBatchPayloadByKey(t *testing.T) {
	var delivered sync.Map
	var count atomic.Int64
	p := newTestPartitioned(t, 3, WithBatchHandler(func(batch []*Timeout) {
		for _, to := range batch {
			delivered.Store(to.Payload().(int), true)
			count.Add(1)
		}
	}))
	const n = 60
	for i := 0; i < n; i++ {
		key := "deal-" + string(rune('a'+i%7))
		if _, err := p.ScheduleBatchAfterKey(key, 20*time.Millisecond, i); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, 5*time.Second, func() bool { return count.Load() == n })
	for i := 0; i < n; i++ {
		if _, ok := delivered.Load(i); !ok {
			t.Fatalf("payload %d never delivered", i)
		}
	}
}

func TestPartitionedBatchRequiresHandler(t *testing.T) {
	p := newTestPartitioned(t, 2)
	if _, err := p.ScheduleBatchAfterKey("k", time.Second, 1); !errors.Is(err, ErrNoBatchHandler) {
		t.Fatalf("got %v, want ErrNoBatchHandler", err)
	}
}

func TestPartitionedPeriodicAndCancel(t *testing.T) {
	p := newTestPartitioned(t, 2)
	var fires atomic.Int64
	to, err := p.ScheduleEveryKey("deal-7", 10*time.Millisecond, 15*time.Millisecond, func() { fires.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 3*time.Second, func() bool { return fires.Load() >= 3 })
	to.Cancel()
}
