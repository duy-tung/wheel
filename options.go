package wheel

import (
	"errors"
	"fmt"
	"time"
)

// Defaults chosen for a general-purpose server workload; every one of them
// is a scaling knob from the design spec (SPEC.md §5).
const (
	DefaultTickDuration  = 10 * time.Millisecond
	DefaultWheelSize     = 1024
	DefaultWorkers       = 4
	DefaultBatchSize     = 256
	DefaultQueueCapacity = 64
)

var (
	// ErrStopped is returned when scheduling on a stopped (or never
	// started and already stopped) wheel.
	ErrStopped = errors.New("wheel: stopped")
	// ErrNotStarted is returned when scheduling before Start.
	ErrNotStarted = errors.New("wheel: not started")
	// ErrNilTask is returned when a nil task function is scheduled.
	ErrNilTask = errors.New("wheel: nil task")
	// ErrInvalidPeriod is returned by ScheduleEvery for a non-positive period.
	ErrInvalidPeriod = errors.New("wheel: period must be positive")
	// ErrNoBatchHandler is returned by ScheduleBatch* on a wheel without a
	// custom BatchHandler: the default handler only runs tasks, so a
	// payload-only timeout would be silently dropped.
	ErrNoBatchHandler = errors.New("wheel: ScheduleBatch requires WithBatchHandler")
)

// BatchHandler receives every timeout due at a tick, chunked to at most
// BatchSize entries. This is the batching hook: a custom handler can turn a
// batch of due deals into a single multi-row database update or one Kafka
// produce instead of per-event work.
//
// The batch slice is pooled and recycled after the handler returns: do not
// retain it (or subslices of it) beyond the call — copy out anything you
// keep. Retaining the *Timeout values themselves is fine.
type BatchHandler func(batch []*Timeout)

type config struct {
	tickDuration  time.Duration
	wheelSize     int64
	workers       int
	batchSize     int
	queueCapacity int
	waitStrategy  WaitStrategy
	batchHandler  BatchHandler
	clock         func() time.Time // injectable for tests
}

// Option configures a Wheel.
type Option func(*config)

// WithTickDuration sets the tick resolution. Worst-case firing lag is about
// one tick plus executor latency, so smaller ticks trade CPU for precision.
func WithTickDuration(d time.Duration) Option {
	return func(c *config) { c.tickDuration = d }
}

// WithWheelSize sets the number of buckets. Must be a power of two so the
// bucket index is a mask instead of a modulo.
func WithWheelSize(n int) Option {
	return func(c *config) { c.wheelSize = int64(n) }
}

// WithWorkers sets the executor pool size (the "number of threads" knob).
func WithWorkers(n int) Option {
	return func(c *config) { c.workers = n }
}

// WithBatchSize caps how many due timeouts are handed to the BatchHandler
// in one call (the "batch size" knob).
func WithBatchSize(n int) Option {
	return func(c *config) { c.batchSize = n }
}

// WithQueueCapacity sets the executor's batch queue capacity. When full,
// the tick loop blocks rather than dropping work.
func WithQueueCapacity(n int) Option {
	return func(c *config) { c.queueCapacity = n }
}

// WithWaitStrategy selects how the tick loop waits for the next tick edge.
func WithWaitStrategy(s WaitStrategy) Option {
	return func(c *config) { c.waitStrategy = s }
}

// WithBatchHandler replaces the default handler (which runs each timeout's
// own task) with a custom batch consumer.
func WithBatchHandler(h BatchHandler) Option {
	return func(c *config) { c.batchHandler = h }
}

// withClock injects a time source for tests.
func withClock(now func() time.Time) Option {
	return func(c *config) { c.clock = now }
}

func newConfig(opts ...Option) (config, error) {
	c := config{
		tickDuration:  DefaultTickDuration,
		wheelSize:     DefaultWheelSize,
		workers:       DefaultWorkers,
		batchSize:     DefaultBatchSize,
		queueCapacity: DefaultQueueCapacity,
		waitStrategy:  Sleep(),
		clock:         time.Now,
	}
	for _, opt := range opts {
		opt(&c)
	}
	if c.tickDuration <= 0 {
		return c, fmt.Errorf("wheel: tick duration must be positive, got %v", c.tickDuration)
	}
	if c.wheelSize <= 0 || c.wheelSize&(c.wheelSize-1) != 0 {
		return c, fmt.Errorf("wheel: wheel size must be a positive power of two, got %d", c.wheelSize)
	}
	if c.workers <= 0 {
		return c, fmt.Errorf("wheel: workers must be positive, got %d", c.workers)
	}
	if c.batchSize <= 0 {
		return c, fmt.Errorf("wheel: batch size must be positive, got %d", c.batchSize)
	}
	if c.queueCapacity < 0 {
		return c, fmt.Errorf("wheel: queue capacity must be non-negative, got %d", c.queueCapacity)
	}
	if c.waitStrategy == nil {
		return c, errors.New("wheel: wait strategy must not be nil")
	}
	return c, nil
}
