package main

import (
	"fmt"
	"os"
	"sync"
)

const defaultCopyQueueSize = 1024

// copyPool runs file copies concurrently, mirroring Hadoop's
// CopyCommandWithMultiThread. Submissions are queued; when the queue is full,
// the submitting goroutine runs the copy itself (ThreadPoolExecutor's
// CallerRunsPolicy).
type copyPool struct {
	queue chan func() error
	wg    sync.WaitGroup

	mu   sync.Mutex
	errs []error
}

func newCopyPool(threads, queueSize int) *copyPool {
	if threads < 1 {
		threads = 1
	}
	if queueSize < 1 {
		queueSize = defaultCopyQueueSize
	}

	pool := &copyPool{queue: make(chan func() error, queueSize)}
	for i := 0; i < threads; i++ {
		go pool.worker()
	}

	return pool
}

func (p *copyPool) worker() {
	for task := range p.queue {
		p.run(task)
	}
}

func (p *copyPool) run(task func() error) {
	defer p.wg.Done()

	if err := task(); err != nil {
		p.mu.Lock()
		p.errs = append(p.errs, err)
		p.mu.Unlock()
	}
}

func (p *copyPool) submit(task func() error) {
	p.wg.Add(1)

	select {
	case p.queue <- task:
	default:
		// The queue is full; run the task in the caller, like
		// ThreadPoolExecutor.CallerRunsPolicy.
		p.run(task)
	}
}

// wait blocks until every submitted task has finished and returns the errors
// they produced, in completion order.
func (p *copyPool) wait() []error {
	p.wg.Wait()

	p.mu.Lock()
	defer p.mu.Unlock()

	errs := p.errs
	p.errs = nil
	return errs
}

// reportCopyErrors prints errors from copy workers, marks the command as
// failed, and returns the first error.
func reportCopyErrors(errs []error) error {
	var first error

	for _, err := range errs {
		fmt.Fprintln(os.Stderr, err)
		status = 1
		if first == nil {
			first = err
		}
	}

	return first
}

// copyThreads normalizes a -t option value the way Hadoop does.
func copyThreads(threads int) int {
	if threads < 1 {
		return 1
	}

	return threads
}
