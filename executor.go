package wheel

import (
	"sync"
)

// executor is a fixed pool of worker goroutines consuming batches of due
// timeouts from a bounded queue. When the queue is full the tick loop
// blocks on Submit: shedding would silently drop events (e.g. deal stops),
// so backpressure is deliberate and the remedies are the Workers,
// BatchSize, and QueueCapacity knobs.
type executor struct {
	queue   chan []*Timeout
	handler BatchHandler
	wg      sync.WaitGroup
	panics  *atomicCounter
}

func newExecutor(workers, queueCapacity int, handler BatchHandler, panics *atomicCounter) *executor {
	e := &executor{
		queue:   make(chan []*Timeout, queueCapacity),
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
	for batch := range e.queue {
		e.run(batch)
	}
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

// submit blocks until the batch is enqueued.
func (e *executor) submit(batch []*Timeout) {
	e.queue <- batch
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
