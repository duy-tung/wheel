package integration

import (
	"testing"
	"time"
)

// BenchmarkCaseStudyLifecycle drives b.N deals through the complete
// case-study pipeline — CDC publish, timers armed, start fires, stop
// fires, both transitions persisted via batched DB writes — and reports
// deals/s, the unit of the talk's metrics slide (~4.5k deals/s with ~10k
// rows/s of batched updates).
func BenchmarkCaseStudyLifecycle(b *testing.B) {
	db := &MockDB{}
	s := NewScheduler(b, db, SchedulerConfig{
		WheelSize:   1024,
		BatchSize:   1024,
		GuardPeriod: 50 * time.Millisecond,
	})

	begin := time.Now()
	from := begin.Add(50 * time.Millisecond)
	for i := 0; i < b.N; i++ {
		// Stagger starts across a 100ms window so the load is a sustained
		// stream, then stop 100ms after each start.
		start := from.Add(time.Duration(i%100) * time.Millisecond)
		s.Publish(Deal{
			ID:          dealID(i),
			SpecialFrom: start,
			SpecialTo:   start.Add(100 * time.Millisecond),
			Quantity:    1 << 30,
		})
	}
	deadline := time.Now().Add(60 * time.Second)
	for s.CountByStatus()[StatusEnded] != b.N {
		if time.Now().After(deadline) {
			b.Fatalf("only %d/%d deals ended in time", s.CountByStatus()[StatusEnded], b.N)
		}
		time.Sleep(10 * time.Millisecond) // CountByStatus is O(deals); poll gently
	}
	elapsed := time.Since(begin)

	if rows := db.Rows(); rows != 2*b.N {
		b.Fatalf("rows = %d, want %d", rows, 2*b.N)
	}
	b.ReportMetric(float64(b.N)/elapsed.Seconds(), "deals/s")
	b.ReportMetric(float64(db.Rows())/elapsed.Seconds(), "rows/s")
	b.ReportMetric(float64(db.Rows())/float64(db.Writes()), "rows/write")
}
