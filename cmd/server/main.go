package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Snuppik/go-queue/internal/api"
	"github.com/Snuppik/go-queue/internal/config"
	"github.com/Snuppik/go-queue/internal/observ"
)

func main() {
	cfg := config.Load()
	log := observ.NewLogger()

	log.Info("starting go-queue",
		"addr", cfg.Addr,
		"workers", cfg.Workers,
		"queue_size", cfg.QueueSize,
		"db_path", cfg.DBPath,
	)

	srv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           api.New(log).Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	// Root context cancelled on SIGINT/SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Run HTTP server in background; first error cancels the group.
	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case <-ctx.Done():
		log.Info("shutdown signal received, draining...")
	case err := <-errCh:
		if err != nil {
			log.Error("server failed", "err", err)
			os.Exit(1)
		}
	}

	// Graceful shutdown with timeout.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("graceful shutdown failed", "err", err)
		os.Exit(1)
	}

	log.Info("stopped cleanly")
}
