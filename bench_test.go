package wheel

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkSchedule measures raw scheduling throughput (O(1) enqueue).
func BenchmarkSchedule(b *testing.B) {
	w, err := New(WithTickDuration(100*time.Millisecond), WithWheelSize(4096))
	if err != nil {
		b.Fatal(err)
	}
	w.Start()
	defer w.Stop(context.Background())
	task := func() {}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := w.ScheduleAfter(time.Hour, task); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkExpire1M schedules one million timeouts due at (nearly) the same
// time and measures the sweep from first schedule to last execution — the
// "millions of events at the same time" scenario.
func BenchmarkExpire1M(b *testing.B) {
	const n = 1_000_000
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		var fired atomic.Int64
		w, err := New(
			WithTickDuration(time.Millisecond),
			WithWheelSize(4096),
			WithWorkers(8),
			WithBatchSize(4096),
			WithQueueCapacity(1024),
		)
		if err != nil {
			b.Fatal(err)
		}
		w.Start()
		task := func() { fired.Add(1) }
		b.StartTimer()

		at := time.Now().Add(50 * time.Millisecond)
		for j := 0; j < n; j++ {
			if _, err := w.ScheduleAt(at, task); err != nil {
				b.Fatal(err)
			}
		}
		for fired.Load() < n {
			time.Sleep(time.Millisecond)
		}

		b.StopTimer()
		_ = w.Stop(context.Background())
	}
}
