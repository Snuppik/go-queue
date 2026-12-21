package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Snuppik/go-queue/internal/api"
	"github.com/Snuppik/go-queue/internal/config"
	"github.com/Snuppik/go-queue/internal/observ"
	"github.com/Snuppik/go-queue/internal/queue"
	"github.com/Snuppik/go-queue/internal/resilience"
	"github.com/Snuppik/go-queue/internal/store"
	"github.com/Snuppik/go-queue/internal/worker"
)

func main() {
	os.Exit(run())
}

func run() int {
	// --- CLI flags ---------------------------------------------------------
	var showHelp bool
	flag.BoolVar(&showHelp, "h", false, "show help and exit")
	flag.BoolVar(&showHelp, "help", false, "show help and exit")
	flag.Parse()

	if showHelp {
		printHelp()
		return 0
	}

	cfg := config.Load()
	log := observ.NewLogger()

	log.Info("starting go-queue",
		"addr", cfg.Addr,
		"workers", cfg.Workers,
		"queue_size", cfg.QueueSize,
		"db_path", cfg.DBPath,
		"max_attempts", cfg.MaxAttempts,
	)

	// --- Durable store -----------------------------------------------------
	st, err := store.New(cfg.DBPath)
	if err != nil {
		log.Error("open store failed", "err", err)
		return 1
	}

	// --- Queue, handlers, metrics -----------------------------------------
	q := queue.New(cfg.QueueSize)
	metrics := observ.NewMetrics()
	demo := worker.NewDemoHandler(log)

	// Optional demo modes from the environment (also toggleable over HTTP).
	if os.Getenv("DEMO_FAIL") == "1" {
		demo.SetFail(true)
		log.Info("demo fail mode enabled via DEMO_FAIL")
	}
	if os.Getenv("DEMO_SLOW") == "1" {
		demo.SetSlow(true)
		log.Info("demo slow mode enabled via DEMO_SLOW")
	}

	handlers := map[string]worker.Handler{
		"demo":  demo,
		"email": demo,
	}

	// --- Worker pool -------------------------------------------------------
	// workCtx controls job execution. It is separate from the signal context so
	// that in-flight jobs can finish during a graceful drain.
	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()

	pool := worker.New(cfg.Workers, q, st, handlers, log, metrics, cfg.MaxAttempts)
	pool.Start(workCtx)

	// --- Recovery ----------------------------------------------------------
	// Jobs that were queued or running when the process stopped are put back
	// into the in-memory queue. Workers are already running, so a queue smaller
	// than the recovered backlog cannot deadlock startup.
	recovered, err := st.Recover(context.Background())
	if err != nil {
		log.Error("recover jobs failed", "err", err)
		q.Close()
		cancelWork()
		pool.Wait()
		_ = st.Close()
		return 1
	}
	for _, j := range recovered {
		if err := q.Enqueue(context.Background(), j); err != nil {
			log.Error("requeue recovered job failed", "job_id", j.ID, "err", err)
		}
	}
	if len(recovered) > 0 {
		log.Info("recovered jobs from store", "count", len(recovered))
	}

	// --- Metrics gauges ----------------------------------------------------
	metrics.RegisterGauge("goqueue_queue_depth",
		"Number of jobs waiting in the in-memory queue.",
		func() float64 { return float64(q.Len()) })
	metrics.RegisterGauge("goqueue_workers_active",
		"Number of workers currently executing a job.",
		func() float64 { return float64(pool.Active()) })
	metrics.RegisterGauge("goqueue_breaker_state",
		"Circuit breaker state (0=closed, 1=half-open, 2=open).",
		func() float64 { return float64(demo.Breaker().State()) })

	// --- HTTP server -------------------------------------------------------
	limiter := resilience.NewTokenBucket(cfg.RateLimitRPS)
	apiSrv := api.New(log, q, st, metrics, []string{"demo", "email"}, limiter, demo)

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           apiSrv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// Root context cancelled on SIGINT/SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Run HTTP server in background.
	errCh := make(chan error, 1)
	go func() {
		log.Info("http server listening", "addr", cfg.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	exitCode := 0
	select {
	case <-ctx.Done():
		log.Info("shutdown signal received, draining...")
	case err := <-errCh:
		if err != nil {
			log.Error("server failed", "err", err)
			exitCode = 1
		}
	}

	// --- Graceful shutdown -------------------------------------------------
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancelShutdown()

	// 1. Stop accepting new work: /readyz returns 503, new jobs are rejected.
	apiSrv.SetDraining()

	// 2. Stop the HTTP server (waits for in-flight requests).
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("http shutdown failed", "err", err)
		exitCode = 1
	}

	// 3. Close the queue input: workers drain buffered jobs and exit.
	q.Close()

	// 4. Wait for workers and pending retry timers within the remaining budget.
	done := make(chan struct{})
	go func() {
		pool.Wait()
		close(done)
	}()

	remaining := time.Until(deadlineOf(shutdownCtx))
	if remaining < 0 {
		remaining = 0
	}
	select {
	case <-done:
		log.Info("workers drained")
	case <-time.After(remaining):
		log.Warn("drain timeout reached, cancelling in-flight jobs")
		cancelWork()
		<-done
	}

	// 5. Close the database.
	if err := st.Close(); err != nil {
		log.Error("close store failed", "err", err)
		exitCode = 1
	}

	log.Info("stopped cleanly")
	return exitCode
}

func deadlineOf(ctx context.Context) time.Time {
	deadline, _ := ctx.Deadline()
	return deadline
}

func printHelp() {
	fmt.Println(`go-queue — отказоустойчивая очередь задач с worker-пулом

USAGE:
    go-queue [flags]

FLAGS:
    -h, --help    show this help and exit

CONFIGURATION (environment variables):
    ADDR              HTTP listen address (default: :8080)
    WORKERS           Number of worker goroutines (default: 4)
    QUEUE_SIZE        In-memory queue capacity (default: 1024)
    DB_PATH           SQLite database path (default: ./data/go-queue.db)
    MAX_ATTEMPTS      Max retry attempts per job (default: 5)
    SHUTDOWN_TIMEOUT  Graceful drain timeout (default: 10s)
    RATE_LIMIT_RPS    Request rate limit, 0 = disabled (default: 100)
    DEMO_FAIL         1 = start with fail mode enabled (default: 0)
    DEMO_SLOW         1 = start with slow mode enabled (default: 0)

EXAMPLES:
    go run ./cmd/server
    RATE_LIMIT_RPS=0 WORKERS=8 go run ./cmd/server
    ADDR=127.0.0.1:9090 DB_PATH=./tmp/test.db go run ./cmd/server

API:
    POST /v1/jobs           Create job
    GET  /v1/jobs           List jobs (?status=&type=&limit=)
    GET  /v1/jobs/{id}      Get job status
    GET  /metrics           Prometheus metrics (pretty by default)
    GET  /healthz           Liveness check
    GET  /readyz            Readiness check

OUTPUT FORMATS:
    Accept: */* or unset    JSON (default)
    Accept: text/plain      Human-readable table
    Accept: application/json  JSON (for /metrics)

For more details, see docs/USAGE.md`)
}
