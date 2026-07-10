package wheel

import (
	"context"
	"fmt"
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

// BenchmarkCancel measures cancellation cost — an O(1) CAS; the bucket
// node is reclaimed lazily when its slot next expires.
func BenchmarkCancel(b *testing.B) {
	w, err := New(WithTickDuration(100*time.Millisecond), WithWheelSize(4096))
	if err != nil {
		b.Fatal(err)
	}
	w.Start()
	defer w.Stop(context.Background())
	task := func() {}
	timeouts := make([]*Timeout, b.N)
	for i := range timeouts {
		if timeouts[i], err = w.ScheduleAfter(time.Hour, task); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		timeouts[i].Cancel()
	}
}

// BenchmarkPartitionedSchedule measures schedule throughput through the
// key-hashed partitioned front door (4 partitions).
func BenchmarkPartitionedSchedule(b *testing.B) {
	p, err := NewPartitioned(4, WithTickDuration(100*time.Millisecond), WithWheelSize(4096))
	if err != nil {
		b.Fatal(err)
	}
	p.Start()
	defer p.Stop(context.Background())
	task := func() {}
	keys := [8]string{"a", "b", "c", "d", "e", "f", "g", "h"}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			if _, err := p.ScheduleAfterKey(keys[i&7], time.Hour, task); err != nil {
				b.Fatal(err)
			}
			i++
		}
	})
}

// BenchmarkPeriodicFires measures sustained fire capacity with re-arming
// periodic timers — the oversold-guard workload from the case study. The
// offered load (50k timers / 5ms period = 10M fires/s) deliberately
// exceeds what the wheel can deliver, so ns/op reflects saturation
// capacity rather than echoing the arrival rate.
func BenchmarkPeriodicFires(b *testing.B) {
	var fired atomic.Int64
	w, err := New(
		WithTickDuration(time.Millisecond),
		WithWheelSize(1024),
		WithWorkers(4),
		WithBatchSize(4096),
		WithQueueCapacity(1024),
	)
	if err != nil {
		b.Fatal(err)
	}
	w.Start()
	defer w.Stop(context.Background())
	const timers = 50_000
	for i := 0; i < timers; i++ {
		delay := time.Duration(i%5+1) * time.Millisecond // spread across ticks
		if _, err := w.ScheduleEvery(delay, 5*time.Millisecond, func() { fired.Add(1) }); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	start := fired.Load()
	for fired.Load()-start < int64(b.N) {
		time.Sleep(100 * time.Microsecond)
	}
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "fires/s")
}

// BenchmarkBatchSweep measures the same-instant spike end to end through a
// custom BatchHandler (the batched-DB-write path) at three scales.
func BenchmarkBatchSweep(b *testing.B) {
	for _, n := range []int{10_000, 100_000, 1_000_000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				var rows atomic.Int64
				w, err := New(
					WithTickDuration(time.Millisecond),
					WithWheelSize(4096),
					WithWorkers(8),
					WithBatchSize(4096),
					WithQueueCapacity(1024),
					WithBatchHandler(func(batch []*Timeout) {
						rows.Add(int64(len(batch))) // stands in for one multi-row UPDATE
					}),
				)
				if err != nil {
					b.Fatal(err)
				}
				w.Start()
				b.StartTimer()

				at := time.Now().Add(50 * time.Millisecond)
				for j := 0; j < n; j++ {
					if _, err := w.ScheduleBatchAt(at, j); err != nil {
						b.Fatal(err)
					}
				}
				for rows.Load() < int64(n) {
					time.Sleep(time.Millisecond)
				}

				b.StopTimer()
				_ = w.Stop(context.Background())
			}
			b.ReportMetric(float64(n), "events/sweep")
		})
	}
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
