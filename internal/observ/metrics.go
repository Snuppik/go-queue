package observ

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics holds Prometheus collectors for the queue. It uses a dedicated
// registry (not the global default) so multiple instances can coexist in tests.
type Metrics struct {
	reg *prometheus.Registry

	// Accepted counts jobs accepted into the queue.
	Accepted prometheus.Counter
	// Completed counts job outcomes by result label: done, retry, deferred, failed.
	Completed *prometheus.CounterVec
	// Duration observes the duration of a single job execution attempt.
	Duration prometheus.Histogram
	// RateLimited counts requests rejected by the rate limiter.
	RateLimited prometheus.Counter
}

// NewMetrics creates the collectors and registers them in a fresh registry.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	m := &Metrics{
		reg: reg,
		Accepted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "goqueue_jobs_accepted_total",
			Help: "Total number of jobs accepted into the queue.",
		}),
		Completed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "goqueue_jobs_completed_total",
			Help: "Total number of job processing outcomes by result.",
		}, []string{"result"}),
		Duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "goqueue_job_duration_seconds",
			Help:    "Duration of a single job execution attempt in seconds.",
			Buckets: prometheus.DefBuckets,
		}),
		RateLimited: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "goqueue_requests_rate_limited_total",
			Help: "Total number of requests rejected by the rate limiter.",
		}),
	}

	reg.MustRegister(m.Accepted, m.Completed, m.Duration, m.RateLimited)

	// Pre-initialise labels so every result series is visible before the first event.
	for _, result := range []string{"done", "retry", "deferred", "failed"} {
		m.Completed.WithLabelValues(result)
	}

	return m
}

// RegisterGauge registers a gauge whose value is computed on scrape.
func (m *Metrics) RegisterGauge(name, help string, fn func() float64) {
	m.reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: name,
		Help: help,
	}, fn))
}

// Handler returns the Prometheus HTTP handler for the registry.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{})
}
