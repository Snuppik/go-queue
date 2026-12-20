package queue

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Snuppik/go-queue/internal/job"
)

func TestFIFO(t *testing.T) {
	q := New(4)
	ctx := context.Background()

	for _, id := range []string{"1", "2", "3"} {
		if err := q.Enqueue(ctx, job.Job{ID: id}); err != nil {
			t.Fatalf("enqueue %s: %v", id, err)
		}
	}
	if q.Len() != 3 {
		t.Fatalf("len = %d, want 3", q.Len())
	}

	for _, want := range []string{"1", "2", "3"} {
		got, ok := q.Dequeue(ctx)
		if !ok || got.ID != want {
			t.Fatalf("dequeue = %q (ok=%v), want %q", got.ID, ok, want)
		}
	}
}

func TestBackpressure(t *testing.T) {
	q := New(1)
	ctx := context.Background()

	if err := q.Enqueue(ctx, job.Job{ID: "1"}); err != nil {
		t.Fatalf("first enqueue: %v", err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	err := q.Enqueue(waitCtx, job.Job{ID: "2"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
}

func TestCloseDrains(t *testing.T) {
	q := New(4)
	ctx := context.Background()

	for _, id := range []string{"1", "2"} {
		if err := q.Enqueue(ctx, job.Job{ID: id}); err != nil {
			t.Fatalf("enqueue: %v", err)
		}
	}

	q.Close()
	q.Close() // must be idempotent

	for _, want := range []string{"1", "2"} {
		got, ok := q.Dequeue(ctx)
		if !ok || got.ID != want {
			t.Fatalf("dequeue = %q (ok=%v), want %q", got.ID, ok, want)
		}
	}
	if _, ok := q.Dequeue(ctx); ok {
		t.Fatal("expected dequeue from closed empty queue to return false")
	}
	if err := q.Enqueue(ctx, job.Job{ID: "3"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("enqueue after close: err = %v, want ErrClosed", err)
	}
}

func TestDequeueContextCancel(t *testing.T) {
	q := New(1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, ok := q.Dequeue(ctx); ok {
		t.Fatal("expected false for cancelled context")
	}
}

func TestCloseUnblocksBlockedEnqueue(t *testing.T) {
	q := New(1)
	ctx := context.Background()
	if err := q.Enqueue(ctx, job.Job{ID: "1"}); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		// Queue is full and nobody dequeues; Close must unblock this call.
		errCh <- q.Enqueue(ctx, job.Job{ID: "2"})
	}()

	time.Sleep(20 * time.Millisecond)
	q.Close()

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("err = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("blocked Enqueue was not unblocked by Close")
	}
}

func TestConcurrentProducersConsumers(t *testing.T) {
	q := New(8)
	ctx := context.Background()

	const (
		producers = 4
		consumers = 4
		perProd   = 50
		total     = producers * perProd
	)

	var (
		prodWG sync.WaitGroup
		consWG sync.WaitGroup
		mu     sync.Mutex
		seen   = make(map[string]int, total)
	)

	for c := 0; c < consumers; c++ {
		consWG.Add(1)
		go func() {
			defer consWG.Done()
			for {
				j, ok := q.Dequeue(ctx)
				if !ok {
					return
				}
				mu.Lock()
				seen[j.ID]++
				mu.Unlock()
			}
		}()
	}

	for p := 0; p < producers; p++ {
		prodWG.Add(1)
		go func(p int) {
			defer prodWG.Done()
			for i := 0; i < perProd; i++ {
				id := strconv.Itoa(p) + "-" + strconv.Itoa(i)
				if err := q.Enqueue(ctx, job.Job{ID: id}); err != nil {
					t.Errorf("enqueue: %v", err)
					return
				}
			}
		}(p)
	}

	prodWG.Wait()
	q.Close()
	consWG.Wait()

	mu.Lock()
	defer mu.Unlock()
	got := 0
	for _, n := range seen {
		got += n
	}
	if got != total {
		t.Fatalf("received %d jobs, want %d", got, total)
	}
}
