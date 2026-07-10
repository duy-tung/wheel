package wheel

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Partitioned runs P independent wheels, each with its own tick goroutine,
// buckets, and executor, and routes events to a partition by key hash.
// Shared-nothing partitions scale across cores the same way running P
// processes scales across machines — the "partitioning to run on multi
// workloads" knob from the spec.
type Partitioned struct {
	wheels []*Wheel
}

// NewPartitioned creates n wheels, each configured with opts.
func NewPartitioned(n int, opts ...Option) (*Partitioned, error) {
	if n <= 0 {
		return nil, fmt.Errorf("wheel: partitions must be positive, got %d", n)
	}
	p := &Partitioned{wheels: make([]*Wheel, n)}
	for i := range p.wheels {
		w, err := New(opts...)
		if err != nil {
			return nil, err
		}
		p.wheels[i] = w
	}
	return p, nil
}

// Start starts every partition.
func (p *Partitioned) Start() {
	for _, w := range p.wheels {
		w.Start()
	}
}

// Stop stops every partition, waiting for each within the shared context.
func (p *Partitioned) Stop(ctx context.Context) error {
	var errs []error
	for _, w := range p.wheels {
		if err := w.Stop(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Partitions returns the number of partitions.
func (p *Partitioned) Partitions() int { return len(p.wheels) }

// Wheel returns the partition that owns key; the same key always maps to
// the same partition.
func (p *Partitioned) Wheel(key string) *Wheel {
	return p.wheels[fnv1a(key)%uint64(len(p.wheels))]
}

const (
	fnvOffset64 = 14695981039346656037
	fnvPrime64  = 1099511628211
)

// fnv1a is FNV-1a over the string bytes, identical to hash/fnv's 64a (a
// test pins the equivalence, so routing stays stable) but inlinable and
// free of the interface dispatch and []byte conversion on the hot path.
func fnv1a(key string) uint64 {
	h := uint64(fnvOffset64)
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= fnvPrime64
	}
	return h
}

// ScheduleAtKey schedules on the partition owning key. See Wheel.ScheduleAt.
func (p *Partitioned) ScheduleAtKey(key string, at time.Time, task func()) (*Timeout, error) {
	return p.Wheel(key).ScheduleAt(at, task)
}

// ScheduleAfterKey schedules on the partition owning key. See Wheel.ScheduleAfter.
func (p *Partitioned) ScheduleAfterKey(key string, delay time.Duration, task func()) (*Timeout, error) {
	return p.Wheel(key).ScheduleAfter(delay, task)
}

// ScheduleBatchAtKey schedules a payload-only timeout on the partition
// owning key. See Wheel.ScheduleBatchAt.
func (p *Partitioned) ScheduleBatchAtKey(key string, at time.Time, payload any) (*Timeout, error) {
	return p.Wheel(key).ScheduleBatchAt(at, payload)
}

// ScheduleBatchAfterKey schedules a payload-only timeout on the partition
// owning key. See Wheel.ScheduleBatchAfter.
func (p *Partitioned) ScheduleBatchAfterKey(key string, delay time.Duration, payload any) (*Timeout, error) {
	return p.Wheel(key).ScheduleBatchAfter(delay, payload)
}

// ScheduleEveryKey schedules on the partition owning key. See Wheel.ScheduleEvery.
func (p *Partitioned) ScheduleEveryKey(key string, delay, period time.Duration, task func()) (*Timeout, error) {
	return p.Wheel(key).ScheduleEvery(delay, period, task)
}

// Stats returns one snapshot per partition.
func (p *Partitioned) Stats() []Stats {
	out := make([]Stats, len(p.wheels))
	for i, w := range p.wheels {
		out[i] = w.Stats()
	}
	return out
}
