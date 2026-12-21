package worker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Snuppik/go-queue/internal/job"
	"github.com/Snuppik/go-queue/internal/observ"
	"github.com/Snuppik/go-queue/internal/queue"
	"github.com/Snuppik/go-queue/internal/resilience"
	"github.com/Snuppik/go-queue/internal/store"
)

type testEnv struct {
	pool  *Pool
	store *store.Store
	queue *queue.Queue
}

func newTestEnv(t *testing.T, handlers map[string]Handler, maxAttempts, workers int) *testEnv {
	t.Helper()

	st, err := store.New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	q := queue.New(64)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	p := New(workers, q, st, handlers, log, observ.NewMetrics(), maxAttempts)
	p.backoff = func(int) time.Duration { return time.Millisecond }

	ctx, cancel := context.WithCancel(context.Background())
	p.Start(ctx)

	t.Cleanup(func() {
		cancel()
		q.Close()
		p.Wait()
		_ = st.Close()
	})

	return &testEnv{pool: p, store: st, queue: q}
}

func (e *testEnv) enqueue(t *testing.T, typ string) job.Job {
	t.Helper()
	now := time.Now().UTC()
	j := job.Job{
		ID:      uuid.NewString(),
		Type:    typ,
		Payload: json.RawMessage(`{}`),
		Status:  job.StatusQueued,
		NextRun: now,
		Created: now,
		Updated: now,
	}
	if _, err := e.store.Create(context.Background(), j); err != nil {
		t.Fatalf("create job: %v", err)
	}
	if err := e.queue.Enqueue(context.Background(), j); err != nil {
		t.Fatalf("enqueue job: %v", err)
	}
	return j
}

func (e *testEnv) waitStatus(t *testing.T, id string, want job.Status, timeout time.Duration) job.Job {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last job.Job
	for time.Now().Before(deadline) {
		j, err := e.store.Get(context.Background(), id)
		if err == nil {
			last = j
			if j.Status == want {
				return j
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("job %s: status = %q, want %q within %v", id, last.Status, want, timeout)
	return job.Job{}
}

func TestPoolSuccess(t *testing.T) {
	env := newTestEnv(t, map[string]Handler{
		"ok": HandlerFunc(func(context.Context, job.Job) error { return nil }),
	}, 3, 2)

	j := env.enqueue(t, "ok")
	got := env.waitStatus(t, j.ID, job.StatusDone, 2*time.Second)
	if got.Attempts != 1 {
		t.Fatalf("attempts = %d, want 1", got.Attempts)
	}
}

func TestPoolRetryThenSuccess(t *testing.T) {
	var calls atomic.Int32
	env := newTestEnv(t, map[string]Handler{
		"flaky": HandlerFunc(func(context.Context, job.Job) error {
			if calls.Add(1) == 1 {
				return errors.New("first attempt fails")
			}
			return nil
		}),
	}, 3, 1)

	j := env.enqueue(t, "flaky")
	got := env.waitStatus(t, j.ID, job.StatusDone, 2*time.Second)
	if got.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", got.Attempts)
	}
	if calls.Load() != 2 {
		t.Fatalf("handler calls = %d, want 2", calls.Load())
	}
}

func TestPoolPermanentFailure(t *testing.T) {
	env := newTestEnv(t, map[string]Handler{
		"bad": HandlerFunc(func(context.Context, job.Job) error {
			return errors.New("always fails")
		}),
	}, 2, 1)

	j := env.enqueue(t, "bad")
	got := env.waitStatus(t, j.ID, job.StatusFailed, 2*time.Second)
	if got.Attempts != 2 {
		t.Fatalf("attempts = %d, want 2", got.Attempts)
	}
}

func TestPoolBreakerOpenDefersWithoutConsumingAttempt(t *testing.T) {
	env := newTestEnv(t, map[string]Handler{
		"open": HandlerFunc(func(context.Context, job.Job) error {
			return resilience.ErrOpen
		}),
	}, 1, 1)

	j := env.enqueue(t, "open")

	// The job is deferred in a loop (breaker open -> re-enqueue -> repeat).
	// The invariant is that `attempts` never *persists* at 1: the worker marks
	// the job running (attempts+1), the breaker rejects the call, and
	// MarkDeferred rolls the attempt back. A reader can legitimately observe
	// the transient attempts=1 window between these two writes, so poll for a
	// while and require the job to spend most of the time at attempts=0 —
	// a single fixed-instant check would flake on scheduling.
	const samples = 60
	zero, nonZero := 0, 0
	var last job.Job
	for i := 0; i < samples; i++ {
		time.Sleep(10 * time.Millisecond)
		got, err := env.store.Get(context.Background(), j.ID)
		if err != nil {
			t.Fatalf("get job: %v", err)
		}
		last = got
		if got.Status == job.StatusFailed || got.Status == job.StatusDone {
			t.Fatalf("status = %q, want queued/running", got.Status)
		}
		if got.Attempts == 0 {
			zero++
		} else {
			nonZero++
		}
	}
	if zero < nonZero {
		t.Fatalf("attempts = %d in %d/%d samples, want mostly 0 (deferred must not consume an attempt)", last.Attempts, nonZero, samples)
	}
	t.Logf("deferring loop healthy: %d/%d samples at attempts=0", zero, samples)
}

func TestPoolRecoversFromHandlerPanic(t *testing.T) {
	env := newTestEnv(t, map[string]Handler{
		"panic": HandlerFunc(func(context.Context, job.Job) error {
			panic("boom")
		}),
		"ok": HandlerFunc(func(context.Context, job.Job) error { return nil }),
	}, 1, 1)

	bad := env.enqueue(t, "panic")
	env.waitStatus(t, bad.ID, job.StatusFailed, 2*time.Second)

	// The worker must survive the panic and keep processing jobs.
	good := env.enqueue(t, "ok")
	env.waitStatus(t, good.ID, job.StatusDone, 2*time.Second)
}

func TestPoolUnknownTypeFails(t *testing.T) {
	env := newTestEnv(t, map[string]Handler{}, 3, 1)

	j := env.enqueue(t, "no-such-type")
	got := env.waitStatus(t, j.ID, job.StatusFailed, 2*time.Second)
	if got.Attempts != 0 {
		t.Fatalf("attempts = %d, want 0", got.Attempts)
	}
}

func TestPoolDrainsQueueOnClose(t *testing.T) {
	env := newTestEnv(t, map[string]Handler{
		"slow": HandlerFunc(func(ctx context.Context, _ job.Job) error {
			select {
			case <-time.After(5 * time.Millisecond):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}),
	}, 3, 4)

	ids := make([]string, 0, 20)
	for i := 0; i < 20; i++ {
		ids = append(ids, env.enqueue(t, "slow").ID)
	}

	// Close the input while jobs are still pending: workers must drain them.
	env.queue.Close()
	env.pool.Wait()

	for _, id := range ids {
		j, err := env.store.Get(context.Background(), id)
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		if j.Status != job.StatusDone {
			t.Fatalf("job %s status = %q, want done after drain", id, j.Status)
		}
	}
}
