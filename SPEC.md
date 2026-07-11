# SPEC — `wheel`: a Hashed Timing Wheel scheduler for millions of events (Go)

Based on the Tiki.vn Catalog Platform talk *"How do we schedule millions of
events at the same time?"* (05/2022). This document is the specification and
implementation plan; the Go code in this repository implements it.

---

## 1. Background & problem statement

The talk describes Tiki's *deal* lifecycle problem:

- Deals must **start/stop exactly on time** (the moment `special_from` /
  `special_to` is reached).
- Deals can be **oversold** if stopping is late.
- Extra rules exist: priority, `is_hot_sale`, product status changes, and
  updates to a deal *before* it transfers to the running state.

The **old scheduler** was a set of polling workers:

- A start/stop worker looping over **all deals in MySQL**, starting/stopping
  each one.
- An oversold worker looping to count sold items per deal.

Its limits:

- It **cannot scale** — throughput is bounded by MySQL and is impacted
  by/impacts other services' workloads.
- When many deals need updating at once, it is **slow and unpredictable**.
- It cannot handle oversold deals correctly.

## 2. Requirements (from the talk, verbatim intent)

1. It **must not scan the database**.
2. It must completely solve the **oversold deal** problem (stop events fire
   on time, not on the next poll).
3. To prepare for millions of deals, database writes should be applied **in
   batches**.
4. It must prepare solutions for **scaling** when required:
   - number of threads (worker pool size),
   - batch size,
   - **partitioning** to run on multiple workloads/processes.
5. Events must fire with **minimum lag time** (a real scheduled event, not a
   poll cycle).

Supporting techniques named in the talk:

- Load all deals **into memory**.
- Use **CDC** to capture deal changes instead of scanning the database.
- Use an **event bus (Kafka)** to integrate with other systems.
- Admin APIs for debugging.

## 3. Chosen data structure: Hashed Timing Wheel

Reference: Varghese & Lauck, *Hashed and Hierarchical Timing Wheels*
(SOSP '87).

A hashed timing wheel is a circular array of `wheelSize` **buckets**. Time
advances in fixed **ticks** of `tickDuration`. A timer with deadline `d`
ticks in the future is stored in bucket `(currentTick + d) % wheelSize`
together with `remainingRounds = d / wheelSize`. Each tick, the wheel
expires every timer in the current bucket whose `remainingRounds == 0` and
decrements the rest.

Costs: **O(1)** insert and cancel (insert is a CAS publish, so it retries
under contention), and per-tick work proportional to newly arrived timers
plus the occupants of the visited bucket — long-horizon timers are touched
once per wheel revolution to decrement their rounds. Amortized over all
ticks that is constant per timer, which is what makes millions of
concurrently scheduled events feasible, versus O(log n) heaps or O(n)
database scans.

### 3.1 Lessons from the Java library the talk used

The talk adopted `ifesdjeen/hashed-wheel-timer` and had to patch it:

- **Bug: `int` overflow.** Tick arithmetic (deadline in ticks, rounds,
  tick counters) overflows 32-bit ints with long horizons / small ticks.
  The fix was changing the variable types from `int` → `long`.
  → **In this Go implementation every tick/round/deadline quantity is
  `int64` from the start.** A test pins this (deadline further than
  `2^31` ticks away).
- **Tick-tock loop.** The driver is a `for {}` loop with a **wait
  strategy** that delays until the next tick, with **jitter correction**:
  the wait target is computed from the wheel's absolute start time
  (`start + (tick+1) * tickDuration`), never `sleep(tickDuration)`, so
  lateness in one tick does not accumulate into drift.
- **Batching.** When a tick fires, the wheel has *the complete list of
  tasks due at exactly that time*. Instead of running each task inline, it
  **gathers them into a list and hands the list to an executor**. This is
  the hook that enables batched database updates (talk metrics: ~4.5k
  deals/s scheduled, ~10k rows/s updated in MySQL via batching).

## 4. Architecture

```
                         ┌────────────────────────────────────────────┐
                         │                 Wheel                      │
  Schedule/After/At ───▶ │  pending stack (lock-free Treiber)         │
  Cancel ──────────────▶ │  ┌──────────────────────────────────────┐  │
                         │  │ tick-tock goroutine                  │  │
                         │  │  1. wait strategy → next tick edge   │  │
                         │  │  2. drain pending → place in buckets │  │
                         │  │  3. expire bucket[tick % size]       │  │
                         │  │  4. gather expired into batches      │  │
                         │  └───────────────┬──────────────────────┘  │
                         └──────────────────┼─────────────────────────┘
                                            │ []*Timeout (≤ BatchSize)
                                            ▼
                         ┌────────────────────────────────────────────┐
                         │              BatchExecutor                 │
                         │  channel of batches → N worker goroutines  │
                         │  each worker calls BatchHandler(batch)     │
                         └────────────────────────────────────────────┘
```

Partitioned mode (scaling knob #3) runs `P` independent `Wheel`s and routes
each event by a key hash, mirroring "partitioning to run on multi
workloads":

```
  Schedule(key, ...) ── fnv1a(key) % P ──▶ Wheel[i] ──▶ its own executor
```

## 5. Public API

```go
// Construction
w, err := wheel.New(
    wheel.WithTickDuration(10*time.Millisecond), // tick resolution
    wheel.WithWheelSize(1024),                   // power of two
    wheel.WithWorkers(8),                        // executor threads
    wheel.WithBatchSize(512),                    // max tasks per batch
    wheel.WithWaitStrategy(wheel.Sleep()),       // Sleep | Yield | BusySpin
    wheel.WithBatchHandler(func(batch []*wheel.Timeout) { ... }), // optional
)
w.Start()

// Scheduling — O(1)
t, _ := w.ScheduleAfter(5*time.Second, task)     // relative
t, _ := w.ScheduleAt(deadline, task)             // absolute (deal start/stop)
t, _ := w.ScheduleEvery(delay, period, task)     // fixed-rate re-arm

// Batch-payload scheduling: carries data instead of a task; requires a
// custom BatchHandler, which reads it back via t.Payload() and can apply
// the whole due batch at once (one multi-row UPDATE / one Kafka produce).
t, _ := w.ScheduleBatchAt(deadline, payload)
t, _ := w.ScheduleBatchAfter(delay, payload)
// In a custom handler: t.Payload() returns the value; t.Run() executes
// task-style timeouts that share the wheel.

t.Cancel()           // O(1), safe from any goroutine, idempotent
t.State()            // Pending | Expired | Cancelled

// Shutdown
w.Stop(ctx)          // stop ticking, drain executor; ctx bounds the wait

// Introspection (the talk's "admin-api for debugging")
w.Stats()            // scheduled/expired/cancelled counters, pending gauge,
                     // current tick, max observed lag
```

Partitioned variant:

```go
pw, _ := wheel.NewPartitioned(4, opts...)   // 4 wheels, 4 tick loops
pw.Start()
pw.ScheduleAfterKey(dealID, d, task)        // same key → same partition
pw.Stop(ctx)
```

### 5.1 Semantics

- **Resolution.** A timer fires on the first tick edge `≥` its deadline;
  worst-case lag ≈ one `tickDuration` plus executor latency. Choosing
  `tickDuration` trades CPU for precision ("minimum lag time" requirement).
- **Timers due now/past** are placed in the next tick, never dropped.
- **Cancel** is a CAS on the timeout state; the tick loop skips cancelled
  timeouts when their bucket expires (memory is reclaimed at that point,
  the classic hashed-wheel trade-off).
- **Batch handler.** Default handler executes each timeout's own `task`
  function. A custom `BatchHandler` receives the whole due batch — this is
  where "update by batch to the database" plugs in (e.g. one multi-row
  `UPDATE`/Kafka produce per batch instead of per deal). Batch slices are
  pooled and recycled after the handler returns (OPTIMIZATION.md O3):
  handlers must copy anything they retain; retaining the `*Timeout` values
  themselves is fine.
- **Ordering.** Timers due at the same tick are delivered in scheduling
  order within a batch; batches for the same tick may run concurrently on
  different workers. No cross-tick ordering guarantee beyond tick order of
  hand-off — a later tick's handler can finish before an earlier tick's.
  Keyed partitioning does not serialize a key either (each partition still
  has multiple workers); per-key serialization is the application's job.
- **Delivery semantics: at-most-once, in-process.** `Expired` means the
  timeout was handed to the executor, not that its handler completed
  successfully. `BatchHandler` returns no error and failed batches are not
  retried; process death loses all pending timers. Durability, retries,
  and idempotency belong to the application layer (see §10 and the
  integration harness's generation tokens for the pattern).
- **Cancel cannot recall in-flight work.** A timeout already handed to the
  executor runs even if `Cancel` is called meanwhile (for one-shots Cancel
  then returns false). For periodics, a successful Cancel prevents any NEW
  occurrence commit, but occurrences already committed to executor batches
  may still run — under executor backlog more than one can be outstanding.
  Each periodic occurrence is CAS-arbitrated against Cancel in the tick
  loop, so a Cancel that wins prevents that occurrence entirely — the same
  arbitration makes `ErrStopped` from a Schedule-racing-Stop
  authoritative: ErrStopped means the timeout never fired and never will.
  Replacing a schedule still needs application-level versioning — the
  integration harness stamps each payload with a schedule generation and
  drops stale arrivals.
- **Clock behavior.** Tick pacing uses Go's monotonic clock (immune to
  wall-clock jumps); deadline→tick mapping is computed from the wall clock
  at placement time. A wall-clock jump between placement and firing shifts
  wall-clock deadlines by the jump amount, like any wall-clock timer.
- **Backpressure trades lag for delivery.** A full executor queue blocks
  the tick goroutine: nothing is dropped, but every subsequent timer goes
  late (visible in `Stats.MaxLag`) until the executor catches up. The
  "one tick + executor latency" resolution bound assumes the executor is
  provisioned for the load.
- **Stop** prevents new scheduling (returns `ErrStopped`), finishes the
  current tick, closes the executor, and waits for in-flight batches up to
  the context deadline. Every Stop call — concurrent or repeated — waits
  for the full drain. Stop interrupts the built-in wait strategies
  mid-tick (custom strategies can opt in via `CancellableWaitStrategy`),
  so shutdown does not wait out a long tick. Pending (unfired) timers are
  left un-run, reported via `Stats`, and their memory is released once the
  drain completes. Do not call Stop with an unbounded context from inside
  a task or handler (the drain would wait for the very worker running it);
  a stopped wheel cannot be restarted.
- **Schedule racing Stop.** A `Schedule*` call concurrent with Stop either
  returns `ErrStopped` (and the timeout will not run), or returns success
  — in which case the timeout behaves like any other pending timer at
  shutdown: it fires only if the final tick reaches it, and is otherwise
  dropped and released. It is never silently pinned.

## 6. Internal design

### 6.1 Types (all tick math is `int64` — the upstream bug fix, baked in)

- `Wheel`: config, `startTime time.Time`, `buckets []bucket`, `mask int64`
  (`wheelSize-1`), `currentTick atomic.Int64`, pending queue (a lock-free
  Treiber stack threaded through `Timeout.next`; the tick loop swaps the
  head and reverses the chain to preserve scheduling order — see
  OPTIMIZATION.md O1), `executor`, `stats`.
- `bucket`: intrusive doubly-linked list of `*Timeout` (O(1) unlink on
  expire; no per-tick allocation).
- `Timeout`: `deadlineTicks int64`, `remainingRounds int64`, `state
  atomic.Int32`, `task func()`, `period time.Duration` (0 = one-shot),
  prev/next pointers, owning wheel (for re-arming periodic timers).

### 6.2 Tick-tock loop (one goroutine per wheel)

```
for !stopped {
    tick := currentTick + 1
    waitStrategy.WaitUntil(startTime + tick*tickDuration)  // jitter-corrected
    drain pending → compute deadlineTicks, rounds, bucket, link
    b := buckets[tick & mask]
    for t := range b { if t.rounds == 0 { unlink; collect } else { t.rounds-- } }
    chunk collected into ≤ BatchSize slices → executor.Submit(chunk)
    currentTick = tick
    record lag = now - idealTickTime (stats: MaxLag)
}
```

`WaitUntil` receives an **absolute** deadline, so a slow tick is followed by
shorter waits (or immediate catch-up ticks) instead of permanent drift —
the "adjust some jitter to be more accurate" behavior from the talk.

### 6.3 Wait strategies

| Strategy   | Behavior                                          | Use            |
|------------|---------------------------------------------------|----------------|
| `Sleep()`  | `time.Sleep` in slices until deadline (default)   | normal servers |
| `Yield()`  | `runtime.Gosched()` spin                          | low latency    |
| `BusySpin()`| tight loop                                       | lowest latency, dedicates a core |

### 6.4 Batch executor

Fixed pool of `Workers` goroutines reading `[]*Timeout` batches from a
buffered channel. Backpressure: if the channel is full the tick loop blocks
(deliberate — shedding would silently drop deal stops; the knobs are
`Workers`/`BatchSize`/queue capacity). Handler panics are recovered and
counted so one bad task cannot kill a worker.

### 6.5 Partitioning

`Partitioned` = `[]*Wheel` + FNV-1a key hash. Each partition has its own
tick goroutine, buckets, and executor — shared-nothing, so it scales across
cores exactly as running P processes would across machines.

## 7. The deal-scheduler example (`examples/deals`)

A runnable miniature of the talk's end state, wiring the library the way
Tiki wired it:

- **In-memory deal store** (talk: "loading all deals to the memory").
- A **CDC-like change feed** (a channel standing in for MySQL binlog →
  Kafka): deal upserts (re)schedule start/stop timeouts; the old timeout is
  cancelled — this covers the "weird logic: update a deal before it
  transfers to running state".
- **Start/stop events** scheduled at `special_from` / `special_to` via
  `ScheduleAt`.
- **Oversold guard**: a periodic per-deal check via `ScheduleEvery` that
  stops the deal the tick it exceeds quantity — no polling worker.
- A **batch DB writer**: the custom `BatchHandler` groups status
  transitions and applies them as one batched "UPDATE" per due tick
  (printed/simulated), demonstrating the ~10k rows/s batching pattern.

## 8. Testing & verification plan

- **Unit**: option validation; bucket/rounds placement math; cancel before
  fire; cancel-idempotence; periodic re-arm; stop drains; schedule after
  stop fails; past deadlines fire immediately.
- **Overflow regression**: deadline > 2³¹ ticks computes placement without
  wraparound (the upstream Java bug).
- **Timing**: timers fire within tolerance of deadline; drift over many
  ticks stays bounded (jitter correction works).
- **Concurrency**: `-race` on parallel schedule/cancel from many
  goroutines.
- **Batching**: N due-at-same-tick timeouts arrive chunked ≤ BatchSize and
  all fire.
- **Partitioned**: same key → same partition; all partitions fire.
- **Benchmarks**: schedule throughput and 1M-timer expiry sweep.
- **Integration (`integration/`)**: end-to-end replays of the case study
  against a miniature deal scheduler (in-memory store, CDC-style feed,
  mock batched DB that counts writes and scans):
  - deals start/stop on time — every transition lands in the DB within
    tolerance of `special_from`/`special_to`, in order, exactly once;
  - the oversold deal stops the moment sold ≥ quantity, long before
    `special_to`, and a late "ended" event never downgrades it;
  - updating a deal before it transfers to running cancels the old
    schedule (no start at the old time, no duplicate rows);
  - a same-instant spike of 5k deals (10k rows) is written in batched
    round-trips (≥50 rows/write) at ≥2k rows/s with **zero** database
    scans — mirroring the talk's ~10k rows/s metric;
  - the same scenario passes in partitioned mode with work spread across
    partitions;
  - a restart mid-flight rebuilds from an in-memory snapshot and still
    stops running deals at their original `special_to` without re-firing
    starts.

## 9. Milestones

| # | Deliverable                                            |
|---|--------------------------------------------------------|
| 1 | Core wheel: options, buckets, timeout, tick loop       |
| 2 | Wait strategies + jitter-corrected ticking             |
| 3 | Batch executor + custom batch handler                  |
| 4 | Cancel / periodic timers / stats                       |
| 5 | Partitioned wheel                                      |
| 6 | Deal example (CDC feed, oversold guard, batch writer)  |
| 7 | Tests (unit, race, overflow regression) + benchmarks   |

## 10. Non-goals

- Durability/persistence of timers (the talk's system rebuilds state from
  MySQL + CDC on startup; that belongs to the application, as in the
  example).
- Distributed coordination between partitions on different machines
  (partitioning is provided; assignment is the deployer's concern).
- Hierarchical (multi-level) wheels — the talk shipped the *hashed* wheel;
  rounds handle long horizons with O(1) cost.
