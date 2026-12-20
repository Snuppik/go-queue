package config

import (
	"os"
	"strconv"
	"time"
)

// Config holds runtime configuration sourced from environment variables.
type Config struct {
	Addr            string
	Workers         int
	QueueSize       int
	DBPath          string
	MaxAttempts     int
	ShutdownTimeout time.Duration
	RateLimitRPS    int
}

// Load builds a Config from environment variables, applying safe defaults.
func Load() Config {
	return Config{
		Addr:            getString("ADDR", ":8080"),
		Workers:         getInt("WORKERS", 4),
		QueueSize:       getInt("QUEUE_SIZE", 1024),
		DBPath:          getString("DB_PATH", "./data/go-queue.db"),
		MaxAttempts:     getInt("MAX_ATTEMPTS", 5),
		ShutdownTimeout: getDuration("SHUTDOWN_TIMEOUT", 10*time.Second),
		RateLimitRPS:    getInt("RATE_LIMIT_RPS", 100),
	}
}

func getString(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

func getInt(key string, def int) int {
	if v, ok := os.LookupEnv(key); ok {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func getDuration(key string, def time.Duration) time.Duration {
	if v, ok := os.LookupEnv(key); ok {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
