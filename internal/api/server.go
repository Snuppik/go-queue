package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
)

// Server holds dependencies for the HTTP layer.
type Server struct {
	log *slog.Logger
	// TODO(day 3-5): queue, store, metrics, rate limiter will be wired here.
}

// New constructs the API server with a router wired to handlers.
func New(log *slog.Logger) *Server {
	return &Server{log: log}
}

// Handler returns the root http.Handler with all routes registered.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Liveness: process is alive.
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	// Readiness: ready to accept work.
	mux.HandleFunc("GET /readyz", s.handleReadyz)

	// Job API (implemented on day 3-4).
	mux.HandleFunc("POST /v1/jobs", s.notImplemented)
	mux.HandleFunc("GET /v1/jobs", s.notImplemented)
	mux.HandleFunc("GET /v1/jobs/{id}", s.notImplemented)

	return mux
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) notImplemented(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusNotImplemented, map[string]string{"error": "not implemented yet"})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
