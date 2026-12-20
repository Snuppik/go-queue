package observ

import (
	"log/slog"
	"os"
)

// NewLogger builds a structured text logger writing to stdout.
func NewLogger() *slog.Logger {
	h := slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})
	return slog.New(h)
}
