package worker

import (
	"context"

	"github.com/Snuppik/go-queue/internal/job"
)

// Handler executes a single job. A non-nil error signals a failed attempt;
// returning resilience.ErrOpen signals that the circuit breaker is open and the
// job should be retried later without consuming an attempt.
type Handler interface {
	Handle(ctx context.Context, j job.Job) error
}

// HandlerFunc adapts a function to the Handler interface.
type HandlerFunc func(ctx context.Context, j job.Job) error

// Handle implements Handler.
func (f HandlerFunc) Handle(ctx context.Context, j job.Job) error {
	return f(ctx, j)
}
