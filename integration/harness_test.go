// Package integration contains end-to-end tests that replay the case study
// from the talk "How do we schedule millions of events at the same time?"
// (Tiki.vn Catalog Platform, 05/2022) against the wheel library: flash-sale
// deals that must start and stop exactly on time, the oversold-deal
// problem, deal updates before the running state, batched database writes,
// a CDC-style change feed instead of database scans, partitioning, and
// rebuilding the in-memory schedule after a restart.
//
// This file is the test harness: a miniature deal scheduler wired the way
// the talk wired the real one, instrumented so tests can assert on every
// requirement (write batching, zero scans, transition timing).
package integration

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/duy-tung/wheel"
)

// Status is a deal's lifecycle state.
type Status string

const (
	StatusScheduled Status = "scheduled"
	StatusRunning   Status = "running"
	StatusEnded     Status = "ended"
	StatusOversold  Status = "oversold"
)

// Transition is one status change, carried as the wheel batch payload.
// Gen is the deal's schedule generation at the time the transition was
// armed: Cancel cannot recall a timeout already handed to the executor,
// so an update that replaces a deal's schedule bumps the generation and
// handleBatch drops in-flight transitions from the superseded one.
type Transition struct {
	DealID string
	To     Status
	Gen    int64
}

// AppliedTransition is a Transition as recorded by the database, stamped
// with the wall-clock apply time so tests can assert lag bounds.
type AppliedTransition struct {
	Transition
	At time.Time
}

// MockDB stands in for MySQL. Each ApplyBatch is one round-trip no matter
// how many rows it carries — the batching the talk relied on for its ~10k
// rows/s. FullScan exists only so tests can prove the scheduler never uses
// it: the old system's polling workers scanned; the new one must not.
type MockDB struct {
	mu      sync.Mutex
	writes  int
	applied []AppliedTransition
	scans   atomic.Int64
}

func (db *MockDB) ApplyBatch(batch []Transition) {
	now := time.Now()
	db.mu.Lock()
	defer db.mu.Unlock()
	db.writes++
	for _, tr := range batch {
		db.applied = append(db.applied, AppliedTransition{Transition: tr, At: now})
	}
}

// FullScan simulates the old scheduler's "loop to get all deals" query.
// The harness never calls it; tests assert Scans() == 0.
func (db *MockDB) FullScan() []AppliedTransition {
	db.scans.Add(1)
	return db.Applied()
}

func (db *MockDB) Scans() int64 { return db.scans.Load() }

func (db *MockDB) Writes() int {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.writes
}

func (db *MockDB) Rows() int {
	db.mu.Lock()
	defer db.mu.Unlock()
	return len(db.applied)
}

func (db *MockDB) Applied() []AppliedTransition {
	db.mu.Lock()
	defer db.mu.Unlock()
	out := make([]AppliedTransition, len(db.applied))
	copy(out, db.applied)
	return out
}

// AppliedFor returns the transitions applied for one deal, in apply order.
func (db *MockDB) AppliedFor(dealID string) []AppliedTransition {
	var out []AppliedTransition
	for _, a := range db.Applied() {
		if a.DealID == dealID {
			out = append(out, a)
		}
	}
	return out
}

// Deal is the case study's entity: a flash sale with a start time
// (special_from), an end time (special_to), and a sellable quantity.
type Deal struct {
	ID          string
	SpecialFrom time.Time
	SpecialTo   time.Time
	Quantity    int64
}

// DealSnapshot is a deal plus runtime state, used for the restart/rebuild
// scenario ("loading all deals to the memory").
type DealSnapshot struct {
	Deal
	Sold   int64
	Status Status
}

type managedDeal struct {
	Deal
	sold   atomic.Int64
	status Status
	gen    int64 // schedule generation; bumped by every re-arm

	start, stop, guard *wheel.Timeout
}

func (md *managedDeal) cancelTimers() {
	for _, to := range []*wheel.Timeout{md.start, md.stop, md.guard} {
		if to != nil {
			to.Cancel()
		}
	}
}

// timerSource abstracts single vs partitioned wheels so every scenario can
// run in both modes.
type timerSource interface {
	batchAt(key string, at time.Time, payload any) (*wheel.Timeout, error)
	batchAfter(key string, delay time.Duration, payload any) (*wheel.Timeout, error)
	every(key string, delay, period time.Duration, task func()) (*wheel.Timeout, error)
	stop(ctx context.Context) error
	stats() []wheel.Stats
}

type singleSource struct{ w *wheel.Wheel }

func (s singleSource) batchAt(_ string, at time.Time, p any) (*wheel.Timeout, error) {
	return s.w.ScheduleBatchAt(at, p)
}
func (s singleSource) batchAfter(_ string, d time.Duration, p any) (*wheel.Timeout, error) {
	return s.w.ScheduleBatchAfter(d, p)
}
func (s singleSource) every(_ string, d, period time.Duration, task func()) (*wheel.Timeout, error) {
	return s.w.ScheduleEvery(d, period, task)
}
func (s singleSource) stop(ctx context.Context) error { return s.w.Stop(ctx) }
func (s singleSource) stats() []wheel.Stats           { return []wheel.Stats{s.w.Stats()} }

type partitionedSource struct{ p *wheel.Partitioned }

func (s partitionedSource) batchAt(key string, at time.Time, p any) (*wheel.Timeout, error) {
	return s.p.ScheduleBatchAtKey(key, at, p)
}
func (s partitionedSource) batchAfter(key string, d time.Duration, p any) (*wheel.Timeout, error) {
	return s.p.ScheduleBatchAfterKey(key, d, p)
}
func (s partitionedSource) every(key string, d, period time.Duration, task func()) (*wheel.Timeout, error) {
	return s.p.ScheduleEveryKey(key, d, period, task)
}
func (s partitionedSource) stop(ctx context.Context) error { return s.p.Stop(ctx) }
func (s partitionedSource) stats() []wheel.Stats           { return s.p.Stats() }

// SchedulerConfig sizes the harness; zero values take defaults.
type SchedulerConfig struct {
	Partitions  int // <= 1 means a single wheel
	Tick        time.Duration
	WheelSize   int
	Workers     int
	BatchSize   int
	GuardPeriod time.Duration // oversold-guard check period
}

func (c *SchedulerConfig) defaults() {
	if c.Tick == 0 {
		c.Tick = 10 * time.Millisecond
	}
	if c.WheelSize == 0 {
		c.WheelSize = 512
	}
	if c.Workers == 0 {
		c.Workers = 4
	}
	if c.BatchSize == 0 {
		c.BatchSize = 512
	}
	if c.GuardPeriod == 0 {
		c.GuardPeriod = 20 * time.Millisecond
	}
}

// Scheduler is the case-study deal scheduler: all deals in memory, changes
// arriving over a CDC-style feed, start/stop/oversold events fired by the
// timing wheel, and status transitions written to the DB in batches.
type Scheduler struct {
	timers timerSource
	db     *MockDB

	mu    sync.Mutex
	deals map[string]*managedDeal

	guardPeriod time.Duration

	cdc     chan Deal
	cdcDone sync.WaitGroup
}

// NewScheduler builds and starts a scheduler.
func NewScheduler(t testing.TB, db *MockDB, cfg SchedulerConfig) *Scheduler {
	t.Helper()
	cfg.defaults()
	s := &Scheduler{
		db:          db,
		deals:       make(map[string]*managedDeal),
		guardPeriod: cfg.GuardPeriod,
		cdc:         make(chan Deal, 4096),
	}
	opts := []wheel.Option{
		wheel.WithTickDuration(cfg.Tick),
		wheel.WithWheelSize(cfg.WheelSize),
		wheel.WithWorkers(cfg.Workers),
		wheel.WithBatchSize(cfg.BatchSize),
		wheel.WithBatchHandler(s.handleBatch),
	}
	if cfg.Partitions > 1 {
		p, err := wheel.NewPartitioned(cfg.Partitions, opts...)
		if err != nil {
			t.Fatalf("NewPartitioned: %v", err)
		}
		p.Start()
		s.timers = partitionedSource{p}
	} else {
		w, err := wheel.New(opts...)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		w.Start()
		s.timers = singleSource{w}
	}

	// CDC consumer: deal upserts arrive as change events (standing in for
	// MySQL binlog -> Kafka), never via database scans. The channel is
	// captured as a local because Close nils the field under s.mu.
	feed := s.cdc
	s.cdcDone.Add(1)
	go func() {
		defer s.cdcDone.Done()
		for d := range feed {
			s.arm(DealSnapshot{Deal: d, Status: StatusScheduled})
		}
	}()

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = s.Close(ctx)
	})
	return s
}

// Publish emits a deal insert/update onto the CDC feed.
func (s *Scheduler) Publish(d Deal) { s.cdc <- d }

// Restore bulk-loads deals with known runtime state, as done at boot
// ("loading all deals to the memory") after a restart.
func (s *Scheduler) Restore(snaps []DealSnapshot) {
	for _, snap := range snaps {
		s.arm(snap)
	}
}

// Close drains the CDC feed and stops the wheels.
func (s *Scheduler) Close(ctx context.Context) error {
	s.mu.Lock()
	if s.cdc != nil {
		close(s.cdc)
		s.cdc = nil
	}
	s.mu.Unlock()
	s.cdcDone.Wait()
	return s.timers.stop(ctx)
}

func (s *Scheduler) Status(id string) Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	if d := s.deals[id]; d != nil {
		return d.status
	}
	return ""
}

func (s *Scheduler) CountByStatus() map[Status]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[Status]int{}
	for _, d := range s.deals {
		out[d.status]++
	}
	return out
}

// RecordSale simulates checkout traffic against a deal.
func (s *Scheduler) RecordSale(id string, n int64) {
	s.mu.Lock()
	d := s.deals[id]
	s.mu.Unlock()
	if d != nil {
		d.sold.Add(n)
	}
}

// Snapshot captures every deal's persistent + runtime state.
func (s *Scheduler) Snapshot() []DealSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]DealSnapshot, 0, len(s.deals))
	for _, d := range s.deals {
		out = append(out, DealSnapshot{Deal: d.Deal, Sold: d.sold.Load(), Status: d.status})
	}
	return out
}

func (s *Scheduler) Stats() []wheel.Stats { return s.timers.stats() }

// arm installs (or replaces) a deal's timers. An update cancels the
// previous timers and keeps runtime state — this is the talk's "weird
// logic: update a deal (special_from, special_to, ...) before it transfers
// to running state".
func (s *Scheduler) arm(snap DealSnapshot) {
	md := &managedDeal{Deal: snap.Deal, status: snap.Status}
	md.sold.Store(snap.Sold)

	s.mu.Lock()
	if prev := s.deals[md.ID]; prev != nil {
		prev.cancelTimers()
		md.status = prev.status // an update keeps runtime state
		md.sold.Store(prev.sold.Load())
		md.gen = prev.gen + 1 // invalidate the old schedule's in-flight events
	}
	s.deals[md.ID] = md

	if md.status == StatusEnded || md.status == StatusOversold {
		s.mu.Unlock()
		return // terminal: nothing to arm
	}
	var err error
	if md.status == StatusScheduled {
		md.start, err = s.timers.batchAt(md.ID, md.SpecialFrom, Transition{md.ID, StatusRunning, md.gen})
		if err != nil {
			panic(err)
		}
	}
	md.stop, err = s.timers.batchAt(md.ID, md.SpecialTo, Transition{md.ID, StatusEnded, md.gen})
	if err != nil {
		panic(err)
	}
	md.guard, err = s.timers.every(md.ID, s.guardPeriod, s.guardPeriod, s.guardTask(md))
	if err != nil {
		panic(err)
	}
	s.mu.Unlock()
}

// guardTask returns the oversold guard for one deal: a periodic in-memory
// check — no polling worker, no DB scan — that stops the deal the moment
// sold >= quantity, and cancels itself once the deal is finished or has
// been superseded by an update.
func (s *Scheduler) guardTask(md *managedDeal) func() {
	return func() {
		s.mu.Lock()
		if s.deals[md.ID] != md {
			s.mu.Unlock()
			return // superseded by an update; timers already cancelled
		}
		gen := md.gen
		self, stop := md.guard, md.stop
		oversold := md.status == StatusRunning && md.sold.Load() >= md.Quantity
		finished := md.status == StatusEnded || md.status == StatusOversold
		if oversold {
			md.status = StatusOversold
		}
		s.mu.Unlock()
		switch {
		case oversold:
			self.Cancel()
			stop.Cancel()
			// Persist the oversold stop via the batch path; ignore the
			// error a concurrent shutdown would produce.
			_, _ = s.timers.batchAfter(md.ID, 0, Transition{md.ID, StatusOversold, gen})
		case finished:
			self.Cancel()
		}
	}
}

// handleBatch is the wheel's BatchHandler: everything due at a tick in one
// call. Status transitions are validated against the in-memory state and
// the accepted ones are written to the DB as a single batched write;
// task-style timeouts (the oversold guards) just run.
func (s *Scheduler) handleBatch(batch []*wheel.Timeout) {
	var tasks []*wheel.Timeout
	var accepted, retries []Transition

	s.mu.Lock()
	for _, to := range batch {
		tr, ok := to.Payload().(Transition)
		if !ok {
			tasks = append(tasks, to)
			continue
		}
		d := s.deals[tr.DealID]
		switch {
		case d == nil || tr.Gen != d.gen:
			// Stale: Cancel cannot recall a timeout already handed to the
			// executor, so a transition armed under a superseded schedule
			// can still arrive here. The generation mismatch drops it.
		case allowed(d.status, tr.To):
			d.status = tr.To
			accepted = append(accepted, tr)
		case tr.To == StatusEnded && d.status == StatusScheduled:
			// Same-tick batches run concurrently on different workers, so
			// under heavy backlog an "ended" can be applied before its
			// deal's "running". The running event of the same generation is
			// guaranteed in flight (start tick <= stop tick), so requeue
			// the ended for the next tick rather than dropping it.
			retries = append(retries, tr)
		}
	}
	if len(accepted) > 0 {
		// Persist while still holding s.mu so the in-memory status change
		// and the DB write are atomic with respect to other workers —
		// modelling the versioned transactional write a real system needs.
		// Outside the lock, a later transition could persist before an
		// earlier accepted one reached the DB.
		s.db.ApplyBatch(accepted) // one round-trip for the whole batch
	}
	s.mu.Unlock()

	for _, tr := range retries {
		_, _ = s.timers.batchAfter(tr.DealID, 0, tr) // error only at shutdown
	}
	for _, to := range tasks {
		to.Run() // guards take s.mu themselves; must run outside the lock
	}
}

// allowed encodes transition precedence; in particular a late "ended"
// event must never overwrite "oversold".
func allowed(cur, to Status) bool {
	switch to {
	case StatusRunning:
		return cur == StatusScheduled
	case StatusEnded:
		return cur == StatusRunning
	case StatusOversold:
		// The guard flips the in-memory status before persisting, so the
		// DB row arrives with the status already set.
		return cur == StatusRunning || cur == StatusOversold
	default:
		return false
	}
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t testing.TB, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

func dealID(i int) string { return fmt.Sprintf("deal-%05d", i) }
