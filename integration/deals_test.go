package integration

import (
	"context"
	"testing"
	"time"
)

// Tolerances are deliberately loose for shared CI machines; on an idle
// host actual lag is around one tick (10ms).
const (
	fireTolerance  = 300 * time.Millisecond // max acceptable lag after a deadline
	earlyTolerance = 25 * time.Millisecond  // clock-sampling slack before a deadline
)

// TestDealsStartAndStopOnTime covers the core requirement: "stop/start
// deals on time (means: when you update successfully into database)" with
// "minimum lag time". Every deal must transition scheduled -> running ->
// ended, with each transition applied to the DB within tolerance of
// special_from / special_to.
func TestDealsStartAndStopOnTime(t *testing.T) {
	db := &MockDB{}
	s := NewScheduler(t, db, SchedulerConfig{})

	const n = 200
	base := time.Now()
	deals := make([]Deal, n)
	for i := range deals {
		from := base.Add(400*time.Millisecond + time.Duration(i)*time.Millisecond)
		deals[i] = Deal{
			ID:          dealID(i),
			SpecialFrom: from,
			SpecialTo:   from.Add(400 * time.Millisecond),
			Quantity:    1 << 30, // never oversells in this scenario
		}
		s.Publish(deals[i])
	}

	waitFor(t, 10*time.Second, "all deals ended", func() bool {
		return s.CountByStatus()[StatusEnded] == n
	})

	for _, d := range deals {
		got := db.AppliedFor(d.ID)
		if len(got) != 2 || got[0].To != StatusRunning || got[1].To != StatusEnded {
			t.Fatalf("%s: transitions = %+v, want exactly [running, ended]", d.ID, got)
		}
		assertOnTime(t, d.ID+" start", d.SpecialFrom, got[0].At)
		assertOnTime(t, d.ID+" stop", d.SpecialTo, got[1].At)
	}
}

func assertOnTime(t *testing.T, what string, deadline, applied time.Time) {
	t.Helper()
	lag := applied.Sub(deadline)
	if lag < -earlyTolerance {
		t.Fatalf("%s applied %v BEFORE its deadline", what, -lag)
	}
	if lag > fireTolerance {
		t.Fatalf("%s applied %v after its deadline (tolerance %v)", what, lag, fireTolerance)
	}
}

// TestOversoldDealStops covers "it must completely solve the oversold deal
// problem": the moment sold >= quantity the deal must stop — well before
// special_to — and a later "ended" event must never overwrite the oversold
// state.
func TestOversoldDealStops(t *testing.T) {
	db := &MockDB{}
	s := NewScheduler(t, db, SchedulerConfig{})

	d := Deal{
		ID:          "hot-deal",
		SpecialFrom: time.Now().Add(100 * time.Millisecond),
		SpecialTo:   time.Now().Add(3 * time.Second),
		Quantity:    50,
	}
	s.Publish(d)
	waitFor(t, 5*time.Second, "deal running", func() bool {
		return s.Status(d.ID) == StatusRunning
	})

	overselling := time.Now()
	s.RecordSale(d.ID, 60) // past quantity in one burst
	waitFor(t, 5*time.Second, "deal oversold", func() bool {
		return s.Status(d.ID) == StatusOversold
	})
	reaction := time.Since(overselling)
	if reaction > fireTolerance {
		t.Fatalf("oversold detected after %v, want under %v", reaction, fireTolerance)
	}
	if time.Now().After(d.SpecialTo) {
		t.Fatal("oversold was only handled after special_to; the old scheduler's failure mode")
	}

	// The cancelled stop event must not fire later and downgrade the state.
	time.Sleep(400 * time.Millisecond)
	if got := s.Status(d.ID); got != StatusOversold {
		t.Fatalf("status = %s, want oversold to stick", got)
	}
	got := db.AppliedFor(d.ID)
	if len(got) != 2 || got[0].To != StatusRunning || got[1].To != StatusOversold {
		t.Fatalf("transitions = %+v, want exactly [running, oversold]", got)
	}
}

// TestUpdateBeforeRunning covers the "weird logic: update a deal
// (special_from, special_to, ...) before it transfers to running state".
// The update must cancel the original start/stop events: the deal must not
// start at the old time, must start at the new one, and the DB must see
// exactly one running and one ended row.
func TestUpdateBeforeRunning(t *testing.T) {
	db := &MockDB{}
	s := NewScheduler(t, db, SchedulerConfig{})

	base := time.Now()
	d := Deal{
		ID:          "moved-deal",
		SpecialFrom: base.Add(600 * time.Millisecond),
		SpecialTo:   base.Add(1200 * time.Millisecond),
		Quantity:    1 << 30,
	}
	s.Publish(d)
	waitFor(t, 2*time.Second, "deal armed", func() bool {
		return s.Status(d.ID) == StatusScheduled
	})

	// Update before it transfers to running: push everything 400ms later.
	moved := d
	moved.SpecialFrom = base.Add(1000 * time.Millisecond)
	moved.SpecialTo = base.Add(1600 * time.Millisecond)
	s.Publish(moved)

	// At the ORIGINAL start time (+200ms margin) it must still be waiting.
	time.Sleep(time.Until(base.Add(800 * time.Millisecond)))
	if got := s.Status(d.ID); got != StatusScheduled {
		t.Fatalf("deal started on the pre-update schedule: status = %s", got)
	}

	waitFor(t, 5*time.Second, "deal running", func() bool {
		return s.Status(d.ID) == StatusRunning
	})
	waitFor(t, 5*time.Second, "deal ended", func() bool {
		return s.Status(d.ID) == StatusEnded
	})

	got := db.AppliedFor(d.ID)
	if len(got) != 2 || got[0].To != StatusRunning || got[1].To != StatusEnded {
		t.Fatalf("transitions = %+v, want exactly [running, ended] (no duplicates from the old schedule)", got)
	}
	assertOnTime(t, "moved start", moved.SpecialFrom, got[0].At)
	assertOnTime(t, "moved stop", moved.SpecialTo, got[1].At)
}

// TestSameInstantSpikeBatchesWrites covers the headline scenario — a huge
// number of deals due at the same time — and the talk's two remaining
// requirements: writes go to the database in batches (metrics slide: ~4.5k
// deals/s, ~10k rows/s from batching), and the database is never scanned.
func TestSameInstantSpikeBatchesWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("spike test skipped in -short mode")
	}
	db := &MockDB{}
	s := NewScheduler(t, db, SchedulerConfig{
		WheelSize:   1024,
		GuardPeriod: 50 * time.Millisecond, // 5k guards; keep CI load sane
	})

	const n = 5000
	begin := time.Now()
	from := begin.Add(400 * time.Millisecond) // every deal starts at the same instant
	to := from.Add(500 * time.Millisecond)    // and stops at the same instant
	for i := 0; i < n; i++ {
		s.Publish(Deal{ID: dealID(i), SpecialFrom: from, SpecialTo: to, Quantity: 1 << 30})
	}

	waitFor(t, 30*time.Second, "all deals ended", func() bool {
		return s.CountByStatus()[StatusEnded] == n
	})

	rows, writes := db.Rows(), db.Writes()
	if rows != 2*n {
		t.Fatalf("rows = %d, want %d (start+stop per deal)", rows, 2*n)
	}
	avg := float64(rows) / float64(writes)
	if avg < 50 {
		t.Fatalf("avg %.1f rows per DB write (%d rows in %d writes): not batched", avg, rows, writes)
	}
	if scans := db.Scans(); scans != 0 {
		t.Fatalf("database scanned %d times; requirement is: must not scan the database", scans)
	}

	applied := db.Applied()
	last := applied[0].At
	for _, a := range applied {
		if a.At.After(last) {
			last = a.At
		}
	}
	elapsed := last.Sub(begin)
	rate := float64(rows) / elapsed.Seconds()
	t.Logf("case-study metrics: %d deals, %d rows in %d batched writes (avg %.1f rows/write), %.0f rows/s over %v",
		n, rows, writes, avg, rate, elapsed.Round(time.Millisecond))
	if rate < 2000 {
		t.Fatalf("throughput %.0f rows/s; want >= 2000 even on slow CI (talk reports ~10k)", rate)
	}
}

// TestPartitionedCaseStudy runs the full start/stop/oversold scenario in
// partitioned mode — the talk's "partitioning to run on multi workloads"
// scaling answer — and verifies work actually spreads across partitions.
func TestPartitionedCaseStudy(t *testing.T) {
	db := &MockDB{}
	s := NewScheduler(t, db, SchedulerConfig{Partitions: 4})

	const n = 400
	base := time.Now()
	for i := 0; i < n; i++ {
		from := base.Add(200*time.Millisecond + time.Duration(i%50)*10*time.Millisecond)
		s.Publish(Deal{
			ID:          dealID(i),
			SpecialFrom: from,
			SpecialTo:   from.Add(400 * time.Millisecond),
			Quantity:    100,
		})
	}
	// Oversell a handful of running deals.
	oversold := map[string]bool{}
	for i := 0; i < n; i += 79 {
		id := dealID(i)
		oversold[id] = true
		waitFor(t, 10*time.Second, id+" running", func() bool {
			return s.Status(id) == StatusRunning
		})
		s.RecordSale(id, 150)
	}

	waitFor(t, 15*time.Second, "all deals terminal", func() bool {
		c := s.CountByStatus()
		return c[StatusEnded]+c[StatusOversold] == n
	})
	c := s.CountByStatus()
	if c[StatusOversold] != len(oversold) {
		t.Fatalf("oversold = %d, want %d", c[StatusOversold], len(oversold))
	}
	for id := range oversold {
		if got := s.Status(id); got != StatusOversold {
			t.Fatalf("%s = %s, want oversold", id, got)
		}
	}

	busy := 0
	for _, st := range s.Stats() {
		if st.Scheduled > 0 {
			busy++
		}
	}
	if busy < 2 {
		t.Fatalf("deals hashed onto %d partition(s), want spread across >= 2", busy)
	}
}

// TestRestartRebuildsFromMemory covers the boot path: "loading all deals to
// the memory". A scheduler is stopped mid-flight while deals are running;
// a fresh scheduler restores the snapshot and must finish the lifecycle —
// stopping the running deals at their original special_to, without
// re-firing their start events.
func TestRestartRebuildsFromMemory(t *testing.T) {
	db := &MockDB{}
	first := NewScheduler(t, db, SchedulerConfig{})

	const n = 100
	base := time.Now()
	deals := make([]Deal, n)
	for i := range deals {
		deals[i] = Deal{
			ID:          dealID(i),
			SpecialFrom: base.Add(150 * time.Millisecond),
			SpecialTo:   base.Add(2500 * time.Millisecond),
			Quantity:    1 << 30,
		}
		first.Publish(deals[i])
	}
	waitFor(t, 10*time.Second, "all deals running", func() bool {
		return first.CountByStatus()[StatusRunning] == n
	})

	// "Restart": stop the first scheduler mid-flight, before any stop
	// event has fired, and rebuild a fresh one from the snapshot.
	snap := first.Snapshot()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := first.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	second := NewScheduler(t, db, SchedulerConfig{})
	second.Restore(snap)

	waitFor(t, 10*time.Second, "all deals ended after restart", func() bool {
		return second.CountByStatus()[StatusEnded] == n
	})
	for _, d := range deals {
		got := db.AppliedFor(d.ID)
		if len(got) != 2 || got[0].To != StatusRunning || got[1].To != StatusEnded {
			t.Fatalf("%s: transitions across restart = %+v, want exactly [running, ended]", d.ID, got)
		}
		assertOnTime(t, d.ID+" stop after restart", d.SpecialTo, got[1].At)
	}
}
