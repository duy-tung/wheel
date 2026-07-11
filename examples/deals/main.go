// Command deals is a runnable miniature of the system from the talk "How
// do we schedule millions of events at the same time?": flash-sale deals
// that must start and stop exactly on time, an oversold guard, a CDC-style
// change feed instead of database scans, and batched database writes.
//
//	go run ./examples/deals
package main

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/duy-tung/wheel"
)

type status string

const (
	statusScheduled status = "scheduled"
	statusRunning   status = "running"
	statusEnded     status = "ended"
	statusOversold  status = "oversold"
)

type deal struct {
	ID          string
	SpecialFrom time.Time
	SpecialTo   time.Time
	Quantity    int64

	sold   atomic.Int64
	status status
	gen    int64 // schedule generation; bumped on every update

	start, stop, guard *wheel.Timeout // active timeouts, replaced on update
}

// transition is the payload carried by batch-scheduled timeouts; the batch
// handler turns a slice of these into one "multi-row UPDATE". gen stamps
// the schedule generation that armed it: Cancel cannot recall a timeout
// already handed to the executor, so the handler drops transitions whose
// generation no longer matches the deal's (a stale event from before an
// update).
type transition struct {
	dealID string
	to     status
	gen    int64
}

// store is the in-memory deal set ("loading all deals to the memory").
type store struct {
	mu    sync.Mutex
	deals map[string]*deal
}

// batchDB simulates MySQL applied to in batches: each Apply is one
// round-trip regardless of how many rows it updates.
type batchDB struct {
	writes atomic.Int64 // round-trips
	rows   atomic.Int64 // rows updated
}

func (db *batchDB) Apply(batch []transition) {
	db.writes.Add(1)
	db.rows.Add(int64(len(batch)))
}

func main() {
	const (
		numDeals   = 10_000
		horizon    = 3 * time.Second // deals start/stop within this window
		overSellPc = 5               // % of deals that get oversold
	)
	rng := rand.New(rand.NewSource(42))

	st := &store{deals: make(map[string]*deal, numDeals)}
	db := &batchDB{}

	// The batch handler receives everything due at a tick: status
	// transitions (payloads) are validated against the store — stale
	// generations are dropped — and the accepted ones are applied to the
	// DB as one batched write; task-style timeouts (the oversold guards)
	// run after the lock is released, since they take it themselves.
	var w *wheel.Wheel
	handler := func(batch []*wheel.Timeout) {
		var tasks []*wheel.Timeout
		var accepted []transition
		st.mu.Lock()
		for _, to := range batch {
			tr, ok := to.Payload().(transition)
			if !ok {
				tasks = append(tasks, to)
				continue
			}
			d := st.deals[tr.dealID]
			if d == nil || tr.gen != d.gen {
				continue // stale generation: event from a superseded schedule
			}
			// Oversold is terminal: the guard pre-sets it in memory, so
			// its own payload still persists, but a late "ended" can't
			// downgrade it.
			if d.status == statusOversold && tr.to != statusOversold {
				continue
			}
			d.status = tr.to
			accepted = append(accepted, tr)
		}
		if len(accepted) > 0 {
			db.Apply(accepted) // in-memory change + write stay atomic
		}
		st.mu.Unlock()
		for _, to := range tasks {
			to.Run()
		}
	}

	var err error
	w, err = wheel.New(
		wheel.WithTickDuration(10*time.Millisecond),
		wheel.WithWheelSize(1024),
		wheel.WithWorkers(4),
		wheel.WithBatchSize(512),
		wheel.WithBatchHandler(handler),
	)
	if err != nil {
		panic(err)
	}
	w.Start()

	// CDC-style change feed: deal upserts arrive as events (standing in
	// for MySQL binlog -> Kafka), never as database scans. (Re)scheduling
	// cancels the previous timeouts, which covers "update a deal before it
	// transfers to running state".
	cdc := make(chan *deal, 1024)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for d := range cdc {
			scheduleDeal(w, st, d)
		}
	}()

	fmt.Printf("publishing %d deals starting/stopping within %v...\n", numDeals, horizon)
	begin := time.Now()
	for i := 0; i < numDeals; i++ {
		from := begin.Add(time.Duration(rng.Int63n(int64(horizon / 2))))
		d := &deal{
			ID:          fmt.Sprintf("deal-%05d", i),
			SpecialFrom: from,
			SpecialTo:   from.Add(500*time.Millisecond + time.Duration(rng.Int63n(int64(horizon/2)))),
			Quantity:    int64(10 + rng.Intn(90)),
			status:      statusScheduled,
		}
		cdc <- d

		// Exercise the "weird logic": ~2% of deals are updated again
		// before they transfer to running — pushed 200ms later.
		if rng.Intn(50) == 0 {
			cdc <- &deal{
				ID:          d.ID,
				SpecialFrom: d.SpecialFrom.Add(200 * time.Millisecond),
				SpecialTo:   d.SpecialTo.Add(200 * time.Millisecond),
				Quantity:    d.Quantity,
				status:      statusScheduled,
			}
		}
	}

	// Sales simulator: hammer a subset of deals past their quantity so the
	// oversold guard has something to catch.
	stopSales := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopSales:
				return
			case <-time.After(5 * time.Millisecond):
			}
			st.mu.Lock()
			for i := 0; i < numDeals/overSellPc; i += 97 {
				if d := st.deals[fmt.Sprintf("deal-%05d", i)]; d != nil && d.status == statusRunning {
					d.sold.Add(d.Quantity/4 + 1)
				}
			}
			st.mu.Unlock()
		}
	}()

	time.Sleep(horizon + time.Second)
	close(stopSales)
	close(cdc)
	wg.Wait()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.Stop(ctx); err != nil {
		panic(err)
	}

	report(st, db, w.Stats(), time.Since(begin))
}

// scheduleDeal (re)arms a deal's start/stop/guard timeouts. Called from
// the CDC consumer for both inserts and updates.
func scheduleDeal(w *wheel.Wheel, st *store, d *deal) {
	st.mu.Lock()
	defer st.mu.Unlock()

	if prev, ok := st.deals[d.ID]; ok {
		// Update: drop the previous schedule, keep sales counters, and
		// bump the generation so any of the old schedule's events still in
		// flight (Cancel cannot recall dispatched work) are dropped by the
		// batch handler.
		for _, to := range []*wheel.Timeout{prev.start, prev.stop, prev.guard} {
			if to != nil {
				to.Cancel()
			}
		}
		d.sold.Store(prev.sold.Load())
		d.status = prev.status
		d.gen = prev.gen + 1
	}
	st.deals[d.ID] = d

	var err error
	if d.start, err = w.ScheduleBatchAt(d.SpecialFrom, transition{d.ID, statusRunning, d.gen}); err != nil {
		panic(err)
	}
	if d.stop, err = w.ScheduleBatchAt(d.SpecialTo, transition{d.ID, statusEnded, d.gen}); err != nil {
		panic(err)
	}

	// Oversold guard: a periodic in-memory check (no polling worker, no DB
	// scan) that stops the deal the tick it exceeds quantity, and cancels
	// itself once the deal is finished or superseded. Timeout handles are
	// read under st.mu, which scheduleDeal holds while assigning them.
	guard := func() {
		st.mu.Lock()
		if st.deals[d.ID] != d {
			self := d.guard
			st.mu.Unlock()
			self.Cancel() // superseded by an update
			return
		}
		self, stop, gen := d.guard, d.stop, d.gen
		oversold := d.status == statusRunning && d.sold.Load() >= d.Quantity
		finished := d.status == statusEnded || d.status == statusOversold
		if oversold {
			d.status = statusOversold
		}
		st.mu.Unlock()
		switch {
		case oversold:
			self.Cancel()
			stop.Cancel()
			if _, err := w.ScheduleBatchAfter(0, transition{d.ID, statusOversold, gen}); err != nil {
				panic(err)
			}
		case finished:
			self.Cancel()
		}
	}
	if d.guard, err = w.ScheduleEvery(10*time.Millisecond, 10*time.Millisecond, guard); err != nil {
		panic(err)
	}
}

func report(st *store, db *batchDB, s wheel.Stats, elapsed time.Duration) {
	counts := map[status]int{}
	st.mu.Lock()
	for _, d := range st.deals {
		counts[d.status]++
	}
	total := len(st.deals)
	st.mu.Unlock()

	var lines []string
	for k, v := range counts {
		lines = append(lines, fmt.Sprintf("  %-10s %6d", k, v))
	}
	sort.Strings(lines)

	fmt.Printf("\n=== after %v ===\n", elapsed.Round(time.Millisecond))
	fmt.Printf("deals: %d\n%s\n", total, strings.Join(lines, "\n"))
	rows, writes := db.rows.Load(), db.writes.Load()
	avg := float64(0)
	if writes > 0 {
		avg = float64(rows) / float64(writes)
	}
	fmt.Printf("db: %d rows in %d batched writes (avg %.1f rows/write, %.0f rows/s)\n",
		rows, writes, avg, float64(rows)/elapsed.Seconds())
	fmt.Printf("wheel: scheduled=%d expired=%d cancelled=%d pending=%d panics=%d maxLag=%v\n",
		s.Scheduled, s.Expired, s.Cancelled, s.Pending, s.Panics, s.MaxLag.Round(time.Millisecond))
}
