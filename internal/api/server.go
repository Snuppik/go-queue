package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Snuppik/go-queue/internal/job"
	"github.com/Snuppik/go-queue/internal/observ"
	"github.com/Snuppik/go-queue/internal/queue"
	"github.com/Snuppik/go-queue/internal/resilience"
	"github.com/Snuppik/go-queue/internal/store"
)

const maxBodyBytes = 1 << 20 // 1 MiB

// DemoController is implemented by the demo handler to toggle failure modes.
type DemoController interface {
	SetFail(on bool)
	SetSlow(on bool)
}

// Server holds dependencies for the HTTP layer.
type Server struct {
	log     *slog.Logger
	q       *queue.Queue
	st      *store.Store
	metrics *observ.Metrics
	limiter *resilience.TokenBucket
	types   map[string]struct{}
	demo    DemoController

	draining atomic.Bool
}

// New constructs the API server.
func New(
	log *slog.Logger,
	q *queue.Queue,
	st *store.Store,
	m *observ.Metrics,
	types []string,
	limiter *resilience.TokenBucket,
	demo DemoController,
) *Server {
	known := make(map[string]struct{}, len(types))
	for _, t := range types {
		known[t] = struct{}{}
	}
	return &Server{
		log:     log,
		q:       q,
		st:      st,
		metrics: m,
		limiter: limiter,
		types:   known,
		demo:    demo,
	}
}

// SetDraining marks the server as shutting down: /readyz reports 503 and new
// jobs are rejected.
func (s *Server) SetDraining() { s.draining.Store(true) }

// Handler returns the root http.Handler with all routes registered.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	if s.metrics != nil {
		mux.Handle("GET /metrics", observ.PrettyHandler(s.metrics))
	}

	mux.HandleFunc("POST /v1/jobs", s.handleCreateJob)
	mux.HandleFunc("GET /v1/jobs", s.handleListJobs)
	mux.HandleFunc("GET /v1/jobs/{id}", s.handleGetJob)

	mux.HandleFunc("POST /v1/demo/fail", s.handleDemoFail)
	mux.HandleFunc("POST /v1/demo/slow", s.handleDemoSlow)

	return s.withRecover(mux)
}

// withRecover converts handler panics into 500 responses.
func (s *Server) withRecover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.log.Error("panic in http handler", "panic", rec, "path", r.URL.Path)
				writeError(w, http.StatusInternalServerError, "internal error")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if s.draining.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "draining"})
		return
	}
	if err := s.st.Ping(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "db unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

type createJobRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	if s.draining.Load() {
		writeError(w, http.StatusServiceUnavailable, "server is shutting down")
		return
	}

	if !s.limiter.Allow() {
		if s.metrics != nil {
			s.metrics.RateLimited.Inc()
		}
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req createJobRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	req.Type = strings.TrimSpace(req.Type)
	if req.Type == "" {
		writeError(w, http.StatusBadRequest, "type is required")
		return
	}
	if _, ok := s.types[req.Type]; !ok {
		writeError(w, http.StatusBadRequest, "unknown job type")
		return
	}

	payload := req.Payload
	if len(payload) == 0 {
		payload = json.RawMessage(`{}`)
	}
	trimmed := strings.TrimSpace(string(payload))
	if !strings.HasPrefix(trimmed, "{") {
		writeError(w, http.StatusBadRequest, "payload must be a JSON object")
		return
	}

	now := time.Now().UTC()
	j := job.Job{
		ID:             uuid.NewString(),
		IdempotencyKey: strings.TrimSpace(r.Header.Get("Idempotency-Key")),
		Type:           req.Type,
		Payload:        payload,
		Status:         job.StatusQueued,
		Attempts:       0,
		NextRun:        now,
		Created:        now,
		Updated:        now,
	}

	// Idempotent replay: return the existing job instead of creating a new one.
	if j.IdempotencyKey != "" {
		existing, err := s.st.GetByIdempotency(r.Context(), j.IdempotencyKey)
		if err == nil {
			// Return pretty format for text/plain, JSON for application/json
			if wantsPretty(r) {
				writePretty(w, http.StatusOK, observ.FormatJobPretty(existing))
			} else {
				writeJSON(w, http.StatusOK, map[string]any{
					"id": existing.ID, "status": existing.Status, "duplicate": true,
				})
			}
			return
		}
		if !errors.Is(err, store.ErrNotFound) {
			s.log.Error("idempotency lookup failed", "err", err)
			writeError(w, http.StatusInternalServerError, "failed to store job")
			return
		}
	}

	if _, err := s.st.Create(r.Context(), j); err != nil {
		// A concurrent request with the same idempotency key may have won the race.
		if j.IdempotencyKey != "" {
			if existing, gErr := s.st.GetByIdempotency(r.Context(), j.IdempotencyKey); gErr == nil {
				if wantsPretty(r) {
					writePretty(w, http.StatusOK, observ.FormatJobPretty(existing))
				} else {
					writeJSON(w, http.StatusOK, map[string]any{
						"id": existing.ID, "status": existing.Status, "duplicate": true,
					})
				}
				return
			}
		}
		s.log.Error("create job failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to store job")
		return
	}

	if err := s.q.Enqueue(r.Context(), j); err != nil {
		s.log.Error("enqueue failed", "job_id", j.ID, "err", err)
		writeError(w, http.StatusServiceUnavailable, "queue unavailable")
		return
	}

	if s.metrics != nil {
		s.metrics.Accepted.Inc()
	}
	s.log.Info("job accepted", "job_id", j.ID, "type", j.Type)

	// Return pretty format for text/plain, JSON for application/json
	if wantsPretty(r) {
		writePretty(w, http.StatusAccepted, observ.FormatJobPretty(j))
	} else {
		writeJSON(w, http.StatusAccepted, map[string]any{"id": j.ID, "status": j.Status})
	}
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	j, err := s.st.Get(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		s.log.Error("get job failed", "job_id", id, "err", err)
		writeError(w, http.StatusInternalServerError, "failed to load job")
		return
	}

	// Return pretty format for text/plain, JSON for application/json
	if wantsPretty(r) {
		writePretty(w, http.StatusOK, observ.FormatJobPretty(j))
	} else {
		writeJSON(w, http.StatusOK, j)
	}
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()

	status := strings.TrimSpace(query.Get("status"))
	if status != "" && !validStatus(status) {
		writeError(w, http.StatusBadRequest, "invalid status filter")
		return
	}

	jobType := strings.TrimSpace(query.Get("type"))
	if jobType != "" {
		if _, ok := s.types[jobType]; !ok {
			writeError(w, http.StatusBadRequest, "invalid type filter")
			return
		}
	}

	limit := 50
	if raw := query.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 {
			writeError(w, http.StatusBadRequest, "limit must be a positive integer")
			return
		}
		limit = n
	}

	jobs, err := s.st.List(r.Context(), status, jobType, limit)
	if err != nil {
		s.log.Error("list jobs failed", "err", err)
		writeError(w, http.StatusInternalServerError, "failed to list jobs")
		return
	}

	// Return pretty format for text/plain, JSON for application/json
	if wantsPretty(r) {
		writePretty(w, http.StatusOK, observ.FormatJobsTable(jobs))
	} else {
		writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
	}
}

func (s *Server) handleDemoFail(w http.ResponseWriter, r *http.Request) {
	s.handleDemoToggle(w, r, true)
}

func (s *Server) handleDemoSlow(w http.ResponseWriter, r *http.Request) {
	s.handleDemoToggle(w, r, false)
}

func (s *Server) handleDemoToggle(w http.ResponseWriter, r *http.Request, fail bool) {
	if s.demo == nil {
		writeError(w, http.StatusNotFound, "demo mode is not available")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var body struct {
		On bool `json:"on"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body")
		return
	}

	if fail {
		s.demo.SetFail(body.On)
		s.log.Info("demo fail mode toggled", "on", body.On)
		writeJSON(w, http.StatusOK, map[string]any{"fail": body.On})
		return
	}
	s.demo.SetSlow(body.On)
	s.log.Info("demo slow mode toggled", "on", body.On)
	writeJSON(w, http.StatusOK, map[string]any{"slow": body.On})
}

func validStatus(s string) bool {
	switch job.Status(s) {
	case job.StatusQueued, job.StatusRunning, job.StatusDone, job.StatusFailed:
		return true
	}
	return false
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writePretty(w http.ResponseWriter, code int, text string) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(code)
	_, _ = w.Write([]byte(text))
}

// wantsPretty возвращает true, если клиент просит текстовый формат.
// По умолчанию (Accept: */*) возвращает JSON для совместимости.
// Для pretty нужно явно указать Accept: text/plain.
func wantsPretty(r *http.Request) bool {
	accept := r.Header.Get("Accept")
	return strings.Contains(accept, "text/plain")
}
