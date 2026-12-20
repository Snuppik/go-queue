package queue

import (
	"context"
	"errors"
	"sync"

	"github.com/Snuppik/go-queue/internal/job"
)

// ErrClosed is returned when enqueueing into a closed queue.
var ErrClosed = errors.New("queue is closed")

// Queue is a bounded in-memory FIFO queue of jobs backed by a channel.
type Queue struct {
	mu        sync.RWMutex
	jobs      chan job.Job
	closed    bool
	done      chan struct{}
	closeOnce sync.Once
}

// New creates a queue with the given capacity.
func New(size int) *Queue {
	if size < 0 {
		size = 0
	}
	return &Queue{
		jobs: make(chan job.Job, size),
		done: make(chan struct{}),
	}
}

// Enqueue adds a job, blocking while the queue is full until ctx is done.
// It returns ErrClosed if the queue has been closed.
func (q *Queue) Enqueue(ctx context.Context, j job.Job) error {
	q.mu.RLock()
	defer q.mu.RUnlock()

	if q.closed {
		return ErrClosed
	}

	select {
	case q.jobs <- j:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-q.done:
		return ErrClosed
	}
}

// Dequeue returns the next job; ok is false when the queue is closed and empty
// or when ctx is done.
func (q *Queue) Dequeue(ctx context.Context) (job.Job, bool) {
	select {
	case j, ok := <-q.jobs:
		if !ok {
			return job.Job{}, false
		}
		return j, true
	case <-ctx.Done():
		return job.Job{}, false
	}
}

// Close closes the queue, allowing consumers to drain remaining jobs.
// It is safe to call Close concurrently with Enqueue and more than once.
func (q *Queue) Close() {
	// Signal senders first so blocked Enqueue calls release the read lock
	// before we take the write lock to close the jobs channel.
	q.closeOnce.Do(func() { close(q.done) })

	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return
	}
	q.closed = true
	close(q.jobs)
}

// Done returns a channel that is closed when the queue is closing.
func (q *Queue) Done() <-chan struct{} {
	return q.done
}

// Len returns the current number of queued jobs.
func (q *Queue) Len() int {
	return len(q.jobs)
}
