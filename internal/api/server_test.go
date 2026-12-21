package api

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Snuppik/go-queue/internal/job"
	"github.com/Snuppik/go-queue/internal/observ"
	"github.com/Snuppik/go-queue/internal/queue"
	"github.com/Snuppik/go-queue/internal/resilience"
	"github.com/Snuppik/go-queue/internal/store"
)

type fakeDemo struct {
	fail atomic.Bool
	slow atomic.Bool
}

func (f *fakeDemo) SetFail(on bool) { f.fail.Store(on) }
func (f *fakeDemo) SetSlow(on bool) { f.slow.Store(on) }

type testAPI struct {
	srv     *Server
	store   *store.Store
	queue   *queue.Queue
	metrics *observ.Metrics
	demo    *fakeDemo
}

func newTestAPI(t *testing.T, limiter *resilience.TokenBucket) *testAPI {
	t.Helper()

	st, err := store.New(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	q := queue.New(64)
	m := observ.NewMetrics()
	demo := &fakeDemo{}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv := New(log, q, st, m, []string{"demo", "email"}, limiter, demo)

	return &testAPI{srv: srv, store: st, queue: q, metrics: m, demo: demo}
}

func (a *testAPI) do(method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	a.srv.Handler().ServeHTTP(rec, req)
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("decode response %q: %v", rec.Body.String(), err)
	}
	return v
}

func TestCreateAndGetJob(t *testing.T) {
	a := newTestAPI(t, nil)

	rec := a.do(http.MethodPost, "/v1/jobs", `{"type":"demo","payload":{"hello":"world"}}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("create status = %d, want 202; body=%s", rec.Code, rec.Body)
	}
	created := decode[map[string]any](t, rec)
	id, _ := created["id"].(string)
	if id == "" || created["status"] != "queued" {
		t.Fatalf("unexpected create response: %v", created)
	}
	if a.queue.Len() != 1 {
		t.Fatalf("queue len = %d, want 1", a.queue.Len())
	}

	rec = a.do(http.MethodGet, "/v1/jobs/"+id, "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("get status = %d, want 200", rec.Code)
	}
	got := decode[job.Job](t, rec)
	if got.ID != id || got.Type != "demo" || got.Status != job.StatusQueued {
		t.Fatalf("unexpected job: %+v", got)
	}
	if string(got.Payload) != `{"hello":"world"}` {
		t.Fatalf("payload = %s", got.Payload)
	}
}

func TestCreateDefaultsPayloadToEmptyObject(t *testing.T) {
	a := newTestAPI(t, nil)

	rec := a.do(http.MethodPost, "/v1/jobs", `{"type":"email"}`, nil)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body=%s", rec.Code, rec.Body)
	}
	created := decode[map[string]any](t, rec)
	got, err := a.store.Get(context.Background(), created["id"].(string))
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if string(got.Payload) != `{}` {
		t.Fatalf("payload = %s, want {}", got.Payload)
	}
}

func TestCreateValidation(t *testing.T) {
	a := newTestAPI(t, nil)

	cases := []struct {
		name string
		body string
	}{
		{"invalid json", `{`},
		{"missing type", `{"payload":{}}`},
		{"blank type", `{"type":"   "}`},
		{"unknown type", `{"type":"nope"}`},
		{"payload not object", `{"type":"demo","payload":"str"}`},
		{"payload array", `{"type":"demo","payload":[1,2]}`},
	}

	for _, tc := range cases {
		rec := a.do(http.MethodPost, "/v1/jobs", tc.body, nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400; body=%s", tc.name, rec.Code, rec.Body)
		}
	}
	if a.queue.Len() != 0 {
		t.Fatalf("queue len = %d, want 0 after invalid requests", a.queue.Len())
	}
}

func TestIdempotency(t *testing.T) {
	a := newTestAPI(t, nil)
	headers := map[string]string{"Idempotency-Key": "abc-123"}

	first := a.do(http.MethodPost, "/v1/jobs", `{"type":"demo"}`, headers)
	if first.Code != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202", first.Code)
	}
	firstBody := decode[map[string]any](t, first)

	second := a.do(http.MethodPost, "/v1/jobs", `{"type":"demo"}`, headers)
	if second.Code != http.StatusOK {
		t.Fatalf("second status = %d, want 200; body=%s", second.Code, second.Body)
	}
	secondBody := decode[map[string]any](t, second)

	if firstBody["id"] != secondBody["id"] {
		t.Fatalf("ids differ: %v vs %v", firstBody["id"], secondBody["id"])
	}
	if secondBody["duplicate"] != true {
		t.Fatalf("duplicate = %v, want true", secondBody["duplicate"])
	}
	if a.queue.Len() != 1 {
		t.Fatalf("queue len = %d, want 1", a.queue.Len())
	}

	jobs, err := a.store.List(context.Background(), "", "", 10)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("stored jobs = %d, want 1", len(jobs))
	}
}

func TestGetNotFound(t *testing.T) {
	a := newTestAPI(t, nil)
	rec := a.do(http.MethodGet, "/v1/jobs/missing", "", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
}

func TestListJobs(t *testing.T) {
	a := newTestAPI(t, nil)

	base := time.Now().UTC().Truncate(time.Microsecond)
	for i, id := range []string{"j1", "j2"} {
		j := job.Job{
			ID: id, Type: "demo", Payload: json.RawMessage(`{}`), Status: job.StatusQueued,
			NextRun: base, Created: base.Add(time.Duration(i) * time.Second), Updated: base,
		}
		if _, err := a.store.Create(context.Background(), j); err != nil {
			t.Fatalf("create: %v", err)
		}
	}
	if err := a.store.MarkDone(context.Background(), "j1"); err != nil {
		t.Fatalf("mark done: %v", err)
	}

	rec := a.do(http.MethodGet, "/v1/jobs?status=done", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	resp := decode[struct {
		Jobs []job.Job `json:"jobs"`
	}](t, rec)
	if len(resp.Jobs) != 1 || resp.Jobs[0].ID != "j1" {
		t.Fatalf("jobs = %+v, want [j1]", resp.Jobs)
	}

	rec = a.do(http.MethodGet, "/v1/jobs?limit=1", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("limit status = %d, want 200", rec.Code)
	}
	resp = decode[struct {
		Jobs []job.Job `json:"jobs"`
	}](t, rec)
	if len(resp.Jobs) != 1 {
		t.Fatalf("len = %d, want 1", len(resp.Jobs))
	}

	for _, path := range []string{"/v1/jobs?status=bogus", "/v1/jobs?limit=0", "/v1/jobs?limit=abc"} {
		rec = a.do(http.MethodGet, path, "", nil)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: status = %d, want 400", path, rec.Code)
		}
	}
}

func TestRateLimit(t *testing.T) {
	a := newTestAPI(t, resilience.NewTokenBucket(1))

	first := a.do(http.MethodPost, "/v1/jobs", `{"type":"demo"}`, nil)
	if first.Code != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202", first.Code)
	}
	second := a.do(http.MethodPost, "/v1/jobs", `{"type":"demo"}`, nil)
	if second.Code != http.StatusTooManyRequests {
		t.Fatalf("second status = %d, want 429; body=%s", second.Code, second.Body)
	}
	if second.Header().Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header")
	}
}

func TestDraining(t *testing.T) {
	a := newTestAPI(t, nil)
	a.srv.SetDraining()

	rec := a.do(http.MethodGet, "/readyz", "", nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("readyz status = %d, want 503", rec.Code)
	}
	rec = a.do(http.MethodPost, "/v1/jobs", `{"type":"demo"}`, nil)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("create while draining = %d, want 503", rec.Code)
	}
	rec = a.do(http.MethodGet, "/healthz", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200", rec.Code)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	a := newTestAPI(t, nil)

	a.do(http.MethodPost, "/v1/jobs", `{"type":"demo"}`, nil)

	// Тестируем pretty-формат (по умолчанию)
	rec := a.do(http.MethodGet, "/metrics", "", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "go-queue metrics") {
		t.Fatalf("metrics body missing pretty header")
	}

	// Тестируем JSON-формат (Prometheus)
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.Header.Set("Accept", "application/json")
	rec = httptest.NewRecorder()
	a.srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics json status = %d, want 200", rec.Code)
	}
	jsonBody := rec.Body.String()
	for _, want := range []string{
		"goqueue_jobs_accepted_total",
		"goqueue_jobs_completed_total",
		"goqueue_job_duration_seconds",
	} {
		if !strings.Contains(jsonBody, want) {
			t.Fatalf("metrics json body missing %q", want)
		}
	}
}

func TestDemoToggles(t *testing.T) {
	a := newTestAPI(t, nil)

	rec := a.do(http.MethodPost, "/v1/demo/fail", `{"on":true}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("fail toggle status = %d, want 200", rec.Code)
	}
	if !a.demo.fail.Load() {
		t.Fatal("expected fail mode on")
	}

	rec = a.do(http.MethodPost, "/v1/demo/slow", `{"on":true}`, nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("slow toggle status = %d, want 200", rec.Code)
	}
	if !a.demo.slow.Load() {
		t.Fatal("expected slow mode on")
	}

	rec = a.do(http.MethodPost, "/v1/demo/fail", `{`, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid toggle body status = %d, want 400", rec.Code)
	}
}
