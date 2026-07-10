package wheel

import (
	"sync"
)

// executor is a fixed pool of worker goroutines consuming batches of due
// timeouts from a bounded queue. When the queue is full the tick loop
// blocks on submit: shedding would silently drop events (e.g. deal stops),
// so backpressure is deliberate and the remedies are the Workers,
// BatchSize, and QueueCapacity knobs.
//
// Batch buffers are pooled: the tick loop takes capacity-BatchSize buffers
// from the pool and workers return them after the handler runs, so batch
// memory reaches a steady state instead of allocating per tick. This is
// why handlers must not retain the batch slice (see BatchHandler).
type executor struct {
	queue   chan *[]*Timeout
	pool    sync.Pool
	handler BatchHandler
	wg      sync.WaitGroup
	panics  *atomicCounter
}

func newExecutor(workers, queueCapacity, batchSize int, handler BatchHandler, panics *atomicCounter) *executor {
	e := &executor{
		queue: make(chan *[]*Timeout, queueCapacity),
		pool: sync.Pool{New: func() any {
			s := make([]*Timeout, 0, batchSize)
			return &s
		}},
		handler: handler,
		panics:  panics,
	}
	e.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go e.worker()
	}
	return e
}

func (e *executor) worker() {
	defer e.wg.Done()
	for bp := range e.queue {
		e.run(*bp)
		clearBatch(bp)
		e.pool.Put(bp)
	}
}

// clearBatch drops the timeout references (so the pool doesn't pin them)
// and resets length for reuse.
func clearBatch(bp *[]*Timeout) {
	s := *bp
	for i := range s {
		s[i] = nil
	}
	*bp = s[:0]
}

// run isolates one batch so a handler panic is recovered and counted
// instead of killing the worker.
func (e *executor) run(batch []*Timeout) {
	defer func() {
		if r := recover(); r != nil {
			e.panics.Add(1)
		}
	}()
	e.handler(batch)
}

// getBatch returns an empty buffer with capacity BatchSize.
func (e *executor) getBatch() *[]*Timeout {
	return e.pool.Get().(*[]*Timeout)
}

// putBatch returns an unused buffer to the pool.
func (e *executor) putBatch(bp *[]*Timeout) {
	e.pool.Put(bp)
}

// submit blocks until the batch is enqueued.
func (e *executor) submit(bp *[]*Timeout) {
	e.queue <- bp
}

// close stops accepting batches and waits for in-flight work to finish.
func (e *executor) close() {
	close(e.queue)
	e.wg.Wait()
}

// defaultHandler runs every timeout's own task, recovering per task so one
// panicking task cannot take down the rest of its batch.
func defaultHandler(panics *atomicCounter) BatchHandler {
	return func(batch []*Timeout) {
		for _, t := range batch {
			runTask(t, panics)
		}
	}
}

func runTask(t *Timeout, panics *atomicCounter) {
	defer func() {
		if r := recover(); r != nil {
			panics.Add(1)
		}
	}()
	t.Run()
}
