# OPTIMIZATION — spec/plan for benchmark-driven performance work

This document is the specification for the optimization pass over the
`wheel` package. It is derived from CPU/alloc profiles of the benchmark
suite (`bench_test.go`, `integration/bench_test.go`); every proposed change
cites the profile evidence that motivates it. Implementation follows this
plan; results are recorded in §7.

Baseline machine: 4-core Intel Xeon VM (shared, noisy — all numbers are
indicative, methodology in §6).

## 1. Baseline

| Benchmark | Baseline | allocs/op | B/op |
|---|---|---|---|
| `BenchmarkSchedule` (parallel) | ~350–840 ns/op | 1 | ~140 |
| `BenchmarkCancel` | ~22 ns/op | 0 | 0 |
| `BenchmarkPartitionedSchedule` | ~250–400 ns/op | 1 | ~138 |
| `BenchmarkPeriodicFires` | ~1000 ns/fire | 0 | 43 |
| `BenchmarkBatchSweep/n=1000000` | ~215–345 ms/sweep | 2.0 per event | 174 per event |
| `BenchmarkExpire1M` | ~300–420 ms | — | — |
| `integration.BenchmarkCaseStudyLifecycle` | ~218k deals/s | — | — |

## 2. Profile evidence

**Schedule path** (`BenchmarkSchedule`, cpuprofile):

```
34.8%  runtime.memclrNoHeapPointers   } pending []* slice growth: realloc,
15.6%  runtime.memmove                } zero, copy — again and again
10.8%  (*Wheel).schedule
 5.2%  time.runtimeNow
~13%   sync.Mutex Lock/lockSlow/Unlock + futex   (pendingMu contention)
```

Half the CPU goes to growing and copying the mutex-guarded `pending`
slice; the mutex itself is the next biggest cost. The single allocation
per op is the `Timeout` itself (96 bytes; unavoidable — the handle is the
API). `alloc_space` confirms ~100% of allocation is in `schedule`.

**Sweep path** (`BenchmarkBatchSweep/n=1000000`):

```
13.7%  (*Wheel).schedule        (the scheduling half of the sweep)
10.8%  (*Wheel).expireTick
~25%   GC: scanobject + findObject + mallocgc + memclr
 4.9%  atomic CAS (timeout state transitions)
```

2 allocs per event: the `Timeout` plus the `any`-boxing of the int payload
(benchmark artifact). The `due` accumulator grows to ~1M entries inside
one tick before being chunked — the same realloc/memclr/memmove pattern as
the pending slice — and per-timeout atomic stats adds contribute ~2M
contended atomics per sweep.

**Periodic path** (`BenchmarkPeriodicFires`): 22% `futex`, i.e. *sleeping*.
The ~1000 ns/op equals the offered rate exactly (10k timers ÷ 10 ms period
= 1M fires/s), so the benchmark measures arrival rate, not capacity — the
wheel keeps up with headroom. The metric must change before it can guide
optimization (§5).

**Partitioned key hash**: `fnv.New64a()+Write([]byte(key))` costs
interface dispatch but, per `-benchmem`, no extra allocation (escape
analysis). Minor win available from an inlined string hash.

**Not worth doing** (measured, rejected): slimming `Timeout` by dropping
the `bucket` back-pointer (96 → 88 bytes) does not change the 96-byte
allocation size class; pooling `Timeout`s is unsafe because callers hold
`*Timeout` handles indefinitely (use-after-free class bugs).

## 3. Optimizations (ranked by expected impact)

### O1 — Lock-free intrusive pending stack (replaces mutex + slice)

Replace `pendingMu + pending []*Timeout` with a Treiber stack
(`atomic.Pointer[Timeout]` head) threaded through the `Timeout.next`
pointer, which is unused until the timeout is placed in a bucket:

- `schedule`: `t.next = head; CAS(head, t)` — no lock, no slice, no
  growth, nothing to zero or copy.
- `placePending`: one atomic `Swap(nil)`, then reverse the chain (the
  stack is LIFO; reversing restores FIFO so the documented
  "scheduling order within a batch" guarantee holds), clearing `next`
  before bucket insertion (bucket.add requires a clean node).
- Periodic re-arms push onto the same stack (they already re-enter via
  the pending queue), removing the `rearm` scratch slice too.

Kills both top profile entries (memclr+memmove ≈ 50%) and the mutex
(~13%). Expected: schedule drops to ~100–200 ns/op and scales with cores
instead of serializing on `pendingMu`.

Risk: low — single consumer (tick goroutine), standard MPSC pattern; the
happens-before edge is the CAS publish. FIFO ordering gets a dedicated
regression test.

### O2 — Cheaper stats: derived Pending gauge + per-tick aggregation

Today: `schedule` = 2 contended atomic adds (`scheduled`, `pending`),
`Cancel` = 2, and the sweep does ~2 atomic adds per expired timeout (~2M
per 1M sweep).

- Derive the gauge instead of maintaining it:
  `Pending = Scheduled − Cancelled − CompletedOneShots` (periodic timers
  stay pending until cancelled, which the formula preserves). `schedule`
  and `Cancel` drop to 1 atomic add each.
- In `expireTick`, count expiries/completions in locals and flush once
  per tick: ~2M atomic adds per 1M-sweep become ~2 per tick.
- Snapshot reads are racy across three counters; clamp Pending at 0.

Expected: −1 contended atomic on every schedule/cancel; measurable sweep
gain. Risk: low; `Stats` semantics unchanged (values, not storage).

### O3 — Pooled, bounded batch buffers in expireTick

Replace the unbounded `due` accumulator with `sync.Pool`-recycled buffers
of capacity `BatchSize`: fill, submit, take a fresh one. Workers clear and
return buffers after the handler runs.

- Removes the ~1M-entry slice growth inside a tick (the sweep's memclr/
  memmove) and the associated GC pressure; batch memory reaches steady
  state after warm-up.
- **Contract change (documented)**: the batch slice is recycled after the
  handler returns — handlers must copy anything they retain. The default
  handler, the example, and the integration harness already comply.

Expected: sweep B/op drops toward the `Timeout`-only floor; less GC.
Risk: medium — the retention contract is new; mitigated by doc updates on
`WithBatchHandler`/`BatchHandler` and a reuse-correctness test (many waves
of batches, exactly-once delivery, no cross-wave corruption).

### O4 — Inline FNV-1a string hash for partition routing

Replace `fnv.New64a()` + `Write([]byte(key))` with a local
`fnv1a(string) uint64` loop: no interface dispatch, no conversion,
trivially inlinable. Expected: small constant win (~tens of ns) on every
`*Key` call. Risk: none (same algorithm; routing stability preserved —
add a test pinning hash-compatibility with the stdlib).

### O5 — Benchmark fixes so results measure what they claim

- `BenchmarkPeriodicFires`: raise offered load above capacity (more
  timers, shorter period) and report achieved `fires/s` so the number is
  a saturation measure, not an echo of the arrival rate.
- `BenchmarkSchedule`: keep as-is (its pathological pending growth is
  exactly what O1 fixes) but note it also exercises drain cost.

## 4. Explicitly out of scope (with reasons)

- **`Timeout` pooling** — user-held handles make reuse a use-after-free
  factory. The one alloc per schedule is the price of the handle API.
- **Struct slimming** — no size-class change (96→88 still allocates 96).
- **Lock-free buckets** — buckets are single-writer (tick goroutine)
  already; there is no contention to remove.
- **Replacing the executor channel** — not on any profile; revisit only
  if a future profile shows it.
- **Hierarchical wheels** — rounds already give O(1) long horizons.

## 5. Test plan

All existing tests must pass unchanged (`-race`, `-count=2`), plus new:

1. **FIFO within a tick** — N timeouts due the same tick, 1 worker, large
   batch: execution order equals scheduling order (pins O1's reversal).
2. **Batch buffer reuse** — many waves of payload batches with a handler
   that copies: every payload delivered exactly once, none corrupted
   (pins O3's recycling).
3. **Derived Pending** — mixed one-shot/periodic/cancelled workload:
   `Pending` matches first-principles expectation at quiesce (pins O2).
4. **Hash compatibility** — `fnv1a(s)` equals stdlib FNV-1a for sample
   keys (pins O4 routing stability).

## 6. Measurement methodology

- Fixed iteration counts (`-benchtime Nx`) with `-count 5`, comparing
  means; the shared VM is noisy, so only >15% deltas count as real.
- Gates: `BenchmarkSchedule` mean improves ≥ 30%; sweep allocs/op and
  B/op drop materially; no regression > 10% on any other benchmark;
  integration suite green under `-race`.

## 7. Results

Same machine, fixed `-benchtime`, means of `-count 5` (schedule paths) or
`-count 3` (sweeps, lifecycle). The VM's timer quantizes to ~100 ns, so
schedule-path numbers step in 100 ns increments.

| Benchmark | Before | After | Δ |
|---|---|---|---|
| `BenchmarkSchedule` ns/op | 321 (300–400, jittery) | **200 (±1, stable)** | **−38%** |
| `BenchmarkSchedule` B/op | 141 | **96** (= the `Timeout` alone) | −32% |
| `BenchmarkBatchSweep/n=1M` time | 247 ms | **160 ms** | **−35%** |
| `BenchmarkBatchSweep/n=1M` B/event | 175 | **105** | −40% |
| `BenchmarkExpire1M` time | 217 ms | **134 ms** | **−38%** |
| `BenchmarkExpire1M` B/op | 173 MB | **97.5 MB** | −44% |
| `BenchmarkPartitionedSchedule` ns/op | 400 | 440 | within noise (quantized ±100 ns) |
| `integration.BenchmarkCaseStudyLifecycle` | 227k deals/s (165–294k spread) | 214k deals/s (181–277k spread) | within noise |

Both §6 gates hold: schedule improved well past 30%, sweep memory dropped
materially, and no benchmark regressed beyond the noise floor. The
allocation floor is now exactly one `Timeout` per event, as predicted —
further B/op reduction requires pooling handles, which §4 rules out.

Notable side effect: `BenchmarkSchedule` variance collapsed (300–400 ns
scatter → 200 ns flat) because the periodic stop-the-world of a giant
pending-slice realloc is gone.
