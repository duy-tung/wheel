# wheel

A hashed timing wheel scheduler for Go, built for **millions of events
scheduled at the same time** — O(1) schedule and cancel, batched execution,
and shared-nothing partitioning.

The design follows the Tiki.vn Catalog Platform talk *"How do we schedule
millions of events at the same time?"* (flash-sale deals that must start
and stop exactly on time, with no database scanning) and the underlying
paper, Varghese & Lauck, *Hashed and Hierarchical Timing Wheels* (SOSP
'87). The full specification and implementation plan is in
[SPEC.md](SPEC.md).

## Highlights

- **Hashed timing wheel core** — a circular bucket array plus a "rounds"
  counter per timer: O(1) insert/cancel, O(1) amortized per tick, long
  horizons without hierarchical levels.
- **All tick math is `int64`** — the Java library the original system
  adopted overflowed 32-bit ints and had to be patched from `int` to
  `long`; that fix is baked in and pinned by a regression test.
- **Jitter-corrected tick-tock loop** — tick edges are absolute
  (`start + tick×tickDuration`), so a late tick shortens the next wait
  instead of drifting. Pluggable wait strategies: `Sleep` (default),
  `Yield`, `BusySpin`.
- **Batched execution** — everything due at a tick is gathered into slices
  of at most `BatchSize` and handed to a worker pool. A custom
  `BatchHandler` turns a batch of due events into one multi-row database
  update or one Kafka produce instead of per-event work.
- **Scaling knobs from the talk** — worker count, batch size, and
  `Partitioned`: P independent wheels routed by key hash.

## Usage

```go
w, _ := wheel.New(
    wheel.WithTickDuration(10*time.Millisecond),
    wheel.WithWheelSize(1024),
    wheel.WithWorkers(8),
    wheel.WithBatchSize(512),
)
w.Start()
defer w.Stop(context.Background())

// One-shot timers (deal start/stop):
t, _ := w.ScheduleAt(deal.SpecialTo, func() { stopDeal(deal) })
t.Cancel() // O(1), idempotent — e.g. the deal was updated

// Periodic (oversold guard):
w.ScheduleEvery(time.Second, time.Second, checkOversold)
```

Batched database writes via payload scheduling:

```go
w, _ := wheel.New(wheel.WithBatchHandler(func(batch []*wheel.Timeout) {
    rows := make([]Transition, 0, len(batch))
    for _, t := range batch {
        rows = append(rows, t.Payload().(Transition))
    }
    db.ApplyBatch(rows) // one round-trip for the whole tick
}))
w.Start()
w.ScheduleBatchAt(deal.SpecialFrom, Transition{deal.ID, Running})
```

Partitioning across cores (or a template for multiple processes):

```go
p, _ := wheel.NewPartitioned(4, opts...)
p.Start()
p.ScheduleAfterKey(dealID, delay, task) // same key → same partition
```

## Example

`examples/deals` is a runnable miniature of the talk's system: 10k deals
fed through a CDC-style change feed (no DB scans), start/stop events fired
on time, a periodic oversold guard, and status transitions applied to a
mock database in batches:

```
$ go run ./examples/deals
publishing 10000 deals starting/stopping within 3s...

=== after 4.01s ===
deals: 10000
  ended        9979
  oversold       21
db: 20000 rows in 386 batched writes (avg 51.8 rows/write, 4988 rows/s)
wheel: scheduled=30564 expired=2027321 cancelled=10564 pending=0 panics=0
```

## Testing

```
go test -race ./...
go test -bench . -run xxx ./...
```

The unit suite covers placement math (including the >2³¹-tick overflow
regression), cancel semantics, periodic re-arm and sub-tick period
clamping, batch chunking, drift bounds, wait-strategy contracts, executor
backpressure (blocked worker + full queue must stall, never drop),
Stop's context bound, panic isolation for both default and custom
handlers, and partition routing (including batch-payload routing by key).

Benchmarks, with numbers from a modest 4-core VM (after the
profile-driven optimization pass documented in
[OPTIMIZATION.md](OPTIMIZATION.md): lock-free pending stack, pooled batch
buffers, per-tick stats aggregation, inlined partition hash):

| Benchmark                  | Measures                            | Result |
|----------------------------|-------------------------------------|--------|
| `BenchmarkSchedule`        | O(1) schedule enqueue               | ~200 ns/op, 1 alloc (the `Timeout`) |
| `BenchmarkCancel`          | O(1) cancel CAS                     | ~22 ns/op |
| `BenchmarkPartitionedSchedule` | schedule via key-hashed partitions | ~250–400 ns/op |
| `BenchmarkPeriodicFires`   | saturation capacity of re-arming timers | reported as fires/s |
| `BenchmarkBatchSweep`      | same-instant spike via BatchHandler | 1M events in ~160ms |
| `BenchmarkExpire1M`        | 1M same-deadline task timers        | ~135ms |
| `integration.BenchmarkCaseStudyLifecycle` | full deal pipeline: CDC → start → stop → batched DB rows | ~220k deals/s, ~440k rows/s |

Note for custom `BatchHandler`s: batch slices are pooled and recycled
after the handler returns — copy anything you retain.

`integration/` replays the talk's case study end-to-end: deals start and
stop within tolerance of their deadlines, an oversold deal is stopped the
moment it sells out (and a late "ended" event can't downgrade it), a deal
updated before running never fires on its old schedule, a 5k-deal
same-instant spike is persisted in batched writes (~500 rows/write,
~10k rows/s) with zero database scans, the same scenario passes in
partitioned mode, and a mid-flight restart rebuilds from the in-memory
snapshot without duplicating transitions.
