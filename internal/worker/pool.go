package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Snuppik/go-queue/internal/job"
	"github.com/Snuppik/go-queue/internal/observ"
	"github.com/Snuppik/go-queue/internal/queue"
	"github.com/Snuppik/go-queue/internal/resilience"
)

// Store is the subset of store.Store used by the worker pool.
type Store interface {
	MarkRunning(ctx context.Context, id string) error
	MarkDone(ctx context.Context, id string) error
	MarkFailed(ctx context.Context, id string) error
	MarkFailedOrRetry(ctx context.Context, id string, nextRun time.Time, maxAttempts int) error
	MarkDeferred(ctx context.Context, id string, nextRun time.Time) error
}

// Pool is a fixed-size worker pool consuming jobs from a queue.
type Pool struct {
	n           int
	q           *queue.Queue
	st          Store
	handlers    map[string]Handler
	log         *slog.Logger
	metrics     *observ.Metrics
	maxAttempts int
	backoff     func(attempt int) time.Duration

	wg     sync.WaitGroup
	active atomic.Int64
}

// New creates a worker pool. Workers are started by Start.
func New(
	n int,
	q *queue.Queue,
	st Store,
	handlers map[string]Handler,
	log *slog.Logger,
	m *observ.Metrics,
	maxAttempts int,
) *Pool {
	if n < 1 {
		n = 1
	}
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	if log == nil {
		log = slog.Default()
	}
	if m == nil {
		m = observ.NewMetrics()
	}
	return &Pool{
		n:           n,
		q:           q,
		st:          st,
		handlers:    handlers,
		log:         log,
		metrics:     m,
		maxAttempts: maxAttempts,
		backoff:     resilience.Backoff,
	}
}

// Start launches n worker goroutines. They stop when the queue is closed and
// drained, or when ctx is cancelled.
func (p *Pool) Start(ctx context.Context) {
	for i := 0; i < p.n; i++ {
		p.wg.Add(1)
		go func(id int) {
			defer p.wg.Done()
			p.workerLoop(ctx, id)
		}(i)
	}
}

// Wait blocks until all workers and pending retry timers have finished.
func (p *Pool) Wait() { p.wg.Wait() }

// Active returns the number of workers currently executing a job.
func (p *Pool) Active() int { return int(p.active.Load()) }

func (p *Pool) workerLoop(ctx context.Context, id int) {
	for {
		j, ok := p.q.Dequeue(ctx)
		if !ok {
			return
		}
		p.process(ctx, j)
	}
}

func (p *Pool) process(ctx context.Context, j job.Job) {
	p.active.Add(1)
	defer p.active.Add(-1)

	h, ok := p.handlers[j.Type]
	if !ok {
		p.log.Error("no handler for job type, marking failed", "job_id", j.ID, "type", j.Type)
		if err := p.st.MarkFailed(ctx, j.ID); err != nil {
			p.log.Error("mark failed", "job_id", j.ID, "err", err)
		}
		p.metrics.Completed.WithLabelValues("failed").Inc()
		return
	}

	if err := p.st.MarkRunning(ctx, j.ID); err != nil {
		p.log.Error("mark running", "job_id", j.ID, "err", err)
		return
	}
	j.Attempts++

	start := time.Now()
	err := safeHandle(ctx, h, j)
	p.metrics.Duration.Observe(time.Since(start).Seconds())

	switch {
	case err == nil:
		if mErr := p.st.MarkDone(ctx, j.ID); mErr != nil {
			p.log.Error("mark done", "job_id", j.ID, "err", mErr)
		}
		p.metrics.Completed.WithLabelValues("done").Inc()
		p.log.Info("job done", "job_id", j.ID, "type", j.Type, "attempt", j.Attempts)

	case errors.Is(err, resilience.ErrOpen):
		// The dependency is unavailable and the breaker rejected the call
		// before the handler ran. Defer without consuming an attempt.
		delay := p.backoff(1)
		next := time.Now().UTC().Add(delay)
		if mErr := p.st.MarkDeferred(ctx, j.ID, next); mErr != nil {
			p.log.Error("mark deferred", "job_id", j.ID, "err", mErr)
		}
		p.metrics.Completed.WithLabelValues("deferred").Inc()
		p.log.Warn("circuit breaker open, job deferred", "job_id", j.ID, "delay", delay.String())
		p.retryLater(ctx, j, delay)

	case ctx.Err() != nil:
		// Shutdown interrupted the execution. Leave the job in the running
		// state: Recover() will requeue it on the next start.
		p.log.Warn("job interrupted by shutdown, left for recovery", "job_id", j.ID, "err", err)

	default:
		delay := p.backoff(j.Attempts)
		next := time.Now().UTC().Add(delay)
		if mErr := p.st.MarkFailedOrRetry(ctx, j.ID, next, p.maxAttempts); mErr != nil {
			p.log.Error("mark failed or retry", "job_id", j.ID, "err", mErr)
		}
		if j.Attempts >= p.maxAttempts {
			p.metrics.Completed.WithLabelValues("failed").Inc()
			p.log.Error("job failed permanently",
				"job_id", j.ID, "type", j.Type, "attempts", j.Attempts, "err", err)
		} else {
			p.metrics.Completed.WithLabelValues("retry").Inc()
			p.log.Warn("job failed, retry scheduled",
				"job_id", j.ID, "attempt", j.Attempts, "delay", delay.String(), "err", err)
			p.retryLater(ctx, j, delay)
		}
	}
}

// retryLater re-enqueues the job after delay in a separate goroutine so the
// worker is not blocked while waiting.
func (p *Pool) retryLater(ctx context.Context, j job.Job, delay time.Duration) {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()

		t := time.NewTimer(delay)
		defer t.Stop()

		select {
		case <-t.C:
			if err := p.q.Enqueue(ctx, j); err != nil {
				if !errors.Is(err, queue.ErrClosed) && !errors.Is(err, context.Canceled) {
					p.log.Warn("retry enqueue failed", "job_id", j.ID, "err", err)
				}
				return
			}
			p.log.Info("job re-enqueued for retry", "job_id", j.ID, "attempt", j.Attempts)
		case <-ctx.Done():
		case <-p.q.Done():
			// Queue is closing: the job stays queued in the store and will be
			// recovered on the next start.
		}
	}()
}

// safeHandle runs the handler and converts a panic into an error so one bad
// job cannot kill a worker.
func safeHandle(ctx context.Context, h Handler, j job.Job) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("handler panic: %v", rec)
		}
	}()
	return h.Handle(ctx, j)
}
