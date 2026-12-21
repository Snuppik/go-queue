package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/Snuppik/go-queue/internal/job"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	st, err := New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func newJob(id string, status job.Status) job.Job {
	now := time.Now().UTC().Truncate(time.Microsecond)
	return job.Job{
		ID:      id,
		Type:    "demo",
		Payload: json.RawMessage(`{"n":1}`),
		Status:  status,
		NextRun: now,
		Created: now,
		Updated: now,
	}
}

func TestCreateGet(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	in := newJob("job-1", job.StatusQueued)
	in.IdempotencyKey = "key-1"
	if _, err := st.Create(ctx, in); err != nil {
		t.Fatalf("create: %v", err)
	}

	got, err := st.Get(ctx, "job-1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.ID != in.ID || got.Type != in.Type || got.Status != in.Status {
		t.Fatalf("unexpected job: %+v", got)
	}
	if got.IdempotencyKey != "key-1" {
		t.Fatalf("idempotency key = %q, want key-1", got.IdempotencyKey)
	}
	if got.Attempts != 0 {
		t.Fatalf("attempts = %d, want 0", got.Attempts)
	}
	if string(got.Payload) != `{"n":1}` {
		t.Fatalf("payload = %s", got.Payload)
	}
	if !got.Created.Equal(in.Created) {
		t.Fatalf("created = %v, want %v", got.Created, in.Created)
	}
}

func TestCreateWithoutIdempotencyKeyTwice(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	for _, id := range []string{"a", "b"} {
		j := newJob(id, job.StatusQueued)
		if _, err := st.Create(ctx, j); err != nil {
			t.Fatalf("create %s without idempotency key: %v", id, err)
		}
	}
}

func TestCreateDuplicateIdempotencyKey(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	a := newJob("a", job.StatusQueued)
	a.IdempotencyKey = "same"
	if _, err := st.Create(ctx, a); err != nil {
		t.Fatalf("create a: %v", err)
	}

	b := newJob("b", job.StatusQueued)
	b.IdempotencyKey = "same"
	if _, err := st.Create(ctx, b); err == nil {
		t.Fatal("expected unique constraint error for duplicate idempotency key")
	}
}

func TestGetNotFound(t *testing.T) {
	st := newTestStore(t)
	_, err := st.Get(context.Background(), "missing")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestGetByIdempotency(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	j := newJob("a", job.StatusQueued)
	j.IdempotencyKey = "key-a"
	if _, err := st.Create(ctx, j); err != nil {
		t.Fatalf("create: %v", err)
	}

	got, err := st.GetByIdempotency(ctx, "key-a")
	if err != nil {
		t.Fatalf("get by idempotency: %v", err)
	}
	if got.ID != "a" {
		t.Fatalf("id = %q, want a", got.ID)
	}

	if _, err := st.GetByIdempotency(ctx, "nope"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	if _, err := st.GetByIdempotency(ctx, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("empty key: err = %v, want ErrNotFound", err)
	}
}

func TestList(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	base := time.Now().UTC().Truncate(time.Microsecond)
	for i, id := range []string{"j1", "j2", "j3"} {
		j := newJob(id, job.StatusQueued)
		j.Created = base.Add(time.Duration(i) * time.Second)
		if _, err := st.Create(ctx, j); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}
	if err := st.MarkDone(ctx, "j2"); err != nil {
		t.Fatalf("mark done: %v", err)
	}

	all, err := st.List(ctx, "", "", 10)
	if err != nil {
		t.Fatalf("list all: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("len(all) = %d, want 3", len(all))
	}
	if all[0].ID != "j3" {
		t.Fatalf("first = %q, want newest j3", all[0].ID)
	}

	done, err := st.List(ctx, string(job.StatusDone), "", 10)
	if err != nil {
		t.Fatalf("list done: %v", err)
	}
	if len(done) != 1 || done[0].ID != "j2" {
		t.Fatalf("done = %+v, want [j2]", done)
	}

	limited, err := st.List(ctx, "", "", 1)
	if err != nil {
		t.Fatalf("list limited: %v", err)
	}
	if len(limited) != 1 {
		t.Fatalf("len(limited) = %d, want 1", len(limited))
	}

	empty, err := st.List(ctx, string(job.StatusFailed), "", 10)
	if err != nil {
		t.Fatalf("list failed: %v", err)
	}
	if empty == nil || len(empty) != 0 {
		t.Fatalf("expected non-nil empty slice, got %#v", empty)
	}
}

func TestListByType(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	// Create jobs with different types
	for i, jType := range []string{"demo", "email", "demo"} {
		j := newJob(fmt.Sprintf("j%d", i), job.StatusQueued)
		j.Type = jType
		if _, err := st.Create(ctx, j); err != nil {
			t.Fatalf("create: %v", err)
		}
	}

	demoJobs, err := st.List(ctx, "", "demo", 10)
	if err != nil {
		t.Fatalf("list demo: %v", err)
	}
	if len(demoJobs) != 2 {
		t.Fatalf("len(demo) = %d, want 2", len(demoJobs))
	}

	emailJobs, err := st.List(ctx, "", "email", 10)
	if err != nil {
		t.Fatalf("list email: %v", err)
	}
	if len(emailJobs) != 1 {
		t.Fatalf("len(email) = %d, want 1", len(emailJobs))
	}

	// Combined filter: status + type
	if err := st.MarkDone(ctx, "j0"); err != nil {
		t.Fatalf("mark done: %v", err)
	}
	doneDemo, err := st.List(ctx, string(job.StatusDone), "demo", 10)
	if err != nil {
		t.Fatalf("list done+demo: %v", err)
	}
	if len(doneDemo) != 1 || doneDemo[0].ID != "j0" {
		t.Fatalf("done+demo = %+v, want [j0]", doneDemo)
	}
}

func TestRecover(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	for id, status := range map[string]job.Status{
		"queued":  job.StatusQueued,
		"running": job.StatusRunning,
		"done":    job.StatusDone,
		"failed":  job.StatusFailed,
	} {
		if _, err := st.Create(ctx, newJob(id, status)); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}

	got, err := st.Recover(ctx)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len(recovered) = %d, want 2", len(got))
	}
	for _, j := range got {
		if j.Status != job.StatusQueued {
			t.Fatalf("recovered %s has status %q, want queued", j.ID, j.Status)
		}
	}

	// Running job must be reset in the database as well.
	running, err := st.Get(ctx, "running")
	if err != nil {
		t.Fatalf("get running: %v", err)
	}
	if running.Status != job.StatusQueued {
		t.Fatalf("running status = %q, want queued", running.Status)
	}
}

func TestMarkRunningAndDone(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	if _, err := st.Create(ctx, newJob("j1", job.StatusQueued)); err != nil {
		t.Fatalf("create: %v", err)
	}

	if err := st.MarkRunning(ctx, "j1"); err != nil {
		t.Fatalf("mark running: %v", err)
	}
	got, _ := st.Get(ctx, "j1")
	if got.Status != job.StatusRunning || got.Attempts != 1 {
		t.Fatalf("after mark running: status=%q attempts=%d", got.Status, got.Attempts)
	}

	if err := st.MarkDone(ctx, "j1"); err != nil {
		t.Fatalf("mark done: %v", err)
	}
	got, _ = st.Get(ctx, "j1")
	if got.Status != job.StatusDone {
		t.Fatalf("after mark done: status=%q", got.Status)
	}

	if err := st.MarkRunning(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("mark running missing: err = %v, want ErrNotFound", err)
	}
	if err := st.MarkDone(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("mark done missing: err = %v, want ErrNotFound", err)
	}
}

func TestMarkFailedOrRetry(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	if _, err := st.Create(ctx, newJob("j1", job.StatusQueued)); err != nil {
		t.Fatalf("create: %v", err)
	}

	// attempt 1 of 3 -> retry
	if err := st.MarkRunning(ctx, "j1"); err != nil {
		t.Fatalf("mark running: %v", err)
	}
	next := time.Now().UTC().Add(time.Minute).Truncate(time.Microsecond)
	if err := st.MarkFailedOrRetry(ctx, "j1", next, 3); err != nil {
		t.Fatalf("mark failed or retry: %v", err)
	}
	got, _ := st.Get(ctx, "j1")
	if got.Status != job.StatusQueued {
		t.Fatalf("status = %q, want queued", got.Status)
	}
	if !got.NextRun.Equal(next) {
		t.Fatalf("next_run = %v, want %v", got.NextRun, next)
	}

	// reach the attempt limit -> failed
	for i := 0; i < 2; i++ {
		if err := st.MarkRunning(ctx, "j1"); err != nil {
			t.Fatalf("mark running: %v", err)
		}
		if err := st.MarkFailedOrRetry(ctx, "j1", next, 3); err != nil {
			t.Fatalf("mark failed or retry: %v", err)
		}
	}
	got, _ = st.Get(ctx, "j1")
	if got.Status != job.StatusFailed {
		t.Fatalf("status = %q, want failed", got.Status)
	}
	if got.Attempts != 3 {
		t.Fatalf("attempts = %d, want 3", got.Attempts)
	}

	if err := st.MarkFailedOrRetry(ctx, "missing", next, 3); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestMarkDeferred(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	if _, err := st.Create(ctx, newJob("j1", job.StatusQueued)); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := st.MarkRunning(ctx, "j1"); err != nil {
		t.Fatalf("mark running: %v", err)
	}
	next := time.Now().UTC().Add(time.Second)
	if err := st.MarkDeferred(ctx, "j1", next); err != nil {
		t.Fatalf("mark deferred: %v", err)
	}

	got, _ := st.Get(ctx, "j1")
	if got.Status != job.StatusQueued {
		t.Fatalf("status = %q, want queued", got.Status)
	}
	if got.Attempts != 0 {
		t.Fatalf("attempts = %d, want 0 (deferred must not consume an attempt)", got.Attempts)
	}

	// Deferred on a job with zero attempts must not go negative.
	if err := st.MarkDeferred(ctx, "j1", next); err != nil {
		t.Fatalf("mark deferred again: %v", err)
	}
	got, _ = st.Get(ctx, "j1")
	if got.Attempts != 0 {
		t.Fatalf("attempts = %d, want 0", got.Attempts)
	}
}

func TestMarkFailed(t *testing.T) {
	st := newTestStore(t)
	ctx := context.Background()

	if _, err := st.Create(ctx, newJob("j1", job.StatusQueued)); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := st.MarkFailed(ctx, "j1"); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	got, _ := st.Get(ctx, "j1")
	if got.Status != job.StatusFailed {
		t.Fatalf("status = %q, want failed", got.Status)
	}
	if err := st.MarkFailed(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestPing(t *testing.T) {
	st := newTestStore(t)
	if err := st.Ping(context.Background()); err != nil {
		t.Fatalf("ping: %v", err)
	}
}
