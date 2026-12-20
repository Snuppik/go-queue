package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/Snuppik/go-queue/internal/job"
	"github.com/Snuppik/go-queue/internal/resilience"
)

const (
	demoBreakerThreshold = 3
	demoBreakerCooldown  = 3 * time.Second
	demoSlowDelay        = 300 * time.Millisecond
)

// DemoHandler simulates an external dependency guarded by a circuit breaker.
// It supports runtime toggles for failure and slow modes, used by the demo
// endpoints to show retries, the breaker and graceful draining.
type DemoHandler struct {
	log       *slog.Logger
	breaker   *resilience.Breaker
	fail      atomic.Bool
	slow      atomic.Bool
	processed atomic.Int64
}

// NewDemoHandler creates the demo handler with a fresh circuit breaker.
func NewDemoHandler(log *slog.Logger) *DemoHandler {
	if log == nil {
		log = slog.Default()
	}
	return &DemoHandler{
		log:     log,
		breaker: resilience.NewBreaker(demoBreakerThreshold, demoBreakerCooldown),
	}
}

// SetFail toggles the "upstream is down" simulation.
func (d *DemoHandler) SetFail(on bool) { d.fail.Store(on) }

// SetSlow toggles the artificial processing delay.
func (d *DemoHandler) SetSlow(on bool) { d.slow.Store(on) }

// Breaker exposes the circuit breaker for metrics.
func (d *DemoHandler) Breaker() *resilience.Breaker { return d.breaker }

// Handle implements Handler.
func (d *DemoHandler) Handle(ctx context.Context, j job.Job) error {
	if d.slow.Load() {
		t := time.NewTimer(demoSlowDelay)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if err := d.breaker.Allow(); err != nil {
		return err
	}

	if d.fail.Load() {
		d.breaker.RecordFailure()
		return errors.New("demo: upstream dependency unavailable")
	}

	d.breaker.RecordSuccess()
	n := d.processed.Add(1)
	d.log.Info("demo handler processed job",
		"job_id", j.ID, "type", j.Type, "processed_total", n)
	return nil
}
