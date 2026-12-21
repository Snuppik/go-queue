package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/Snuppik/go-queue/internal/job"
)

// ErrNotFound is returned when a job does not exist.
var ErrNotFound = errors.New("job not found")

const jobColumns = `id, idempotency, type, payload, status, attempts, next_run, created, updated`

// Store is a durable job store backed by SQLite.
type Store struct {
	db *sql.DB
}

// New opens (or creates) the SQLite database at path and ensures the schema.
func New(path string) (*Store, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("empty database path")
	}

	if !isMemory(path) {
		if dir := filepath.Dir(path); dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return nil, fmt.Errorf("create db dir: %w", err)
			}
		}
	}

	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open db: %w", err)
	}

	// A single connection serialises access and avoids SQLITE_BUSY under
	// concurrent workers. This is plenty for the MVP scale.
	db.SetMaxOpenConns(1)

	if err = db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping db: %w", err)
	}

	for _, pragma := range []string{
		`PRAGMA journal_mode=WAL;`,
		`PRAGMA busy_timeout=5000;`,
		`PRAGMA synchronous=NORMAL;`,
	} {
		if _, err = db.Exec(pragma); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("exec %q: %w", pragma, err)
		}
	}

	_, err = db.Exec(`
		CREATE TABLE IF NOT EXISTS jobs (
			id TEXT PRIMARY KEY,
			idempotency TEXT UNIQUE,
			type TEXT NOT NULL,
			payload TEXT NOT NULL,
			status TEXT NOT NULL,
			attempts INTEGER NOT NULL DEFAULT 0,
			next_run DATETIME NOT NULL,
			created DATETIME NOT NULL,
			updated DATETIME NOT NULL
		);
	`)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("exec create table: %w", err)
	}

	return &Store{db: db}, nil
}

func isMemory(path string) bool {
	return path == ":memory:" || strings.HasPrefix(path, "file::memory:")
}

// Create inserts a job and returns it.
func (s *Store) Create(ctx context.Context, j job.Job) (job.Job, error) {
	// An empty idempotency key is stored as NULL so the UNIQUE index only
	// applies to jobs that actually supplied a key.
	var idempotency any
	if j.IdempotencyKey != "" {
		idempotency = j.IdempotencyKey
	}

	_, err := s.db.ExecContext(
		ctx,
		`INSERT INTO jobs (id, idempotency, type, payload, status, attempts, next_run, created, updated) VALUES (?,?,?,?,?,?,?,?,?)`,
		j.ID,
		idempotency,
		j.Type,
		string(j.Payload),
		string(j.Status),
		j.Attempts,
		j.NextRun,
		j.Created,
		j.Updated,
	)
	if err != nil {
		return job.Job{}, fmt.Errorf("create job: %w", err)
	}

	return j, nil
}

// Get returns a job by id or ErrNotFound.
func (s *Store) Get(ctx context.Context, id string) (job.Job, error) {
	row := s.db.QueryRowContext(
		ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE id=?`,
		id,
	)

	j, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return job.Job{}, ErrNotFound
	}
	if err != nil {
		return job.Job{}, fmt.Errorf("get job: %w", err)
	}
	return j, nil
}

// GetByIdempotency returns a job by its idempotency key or ErrNotFound.
func (s *Store) GetByIdempotency(ctx context.Context, key string) (job.Job, error) {
	if key == "" {
		return job.Job{}, ErrNotFound
	}

	row := s.db.QueryRowContext(
		ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE idempotency=?`,
		key,
	)

	j, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return job.Job{}, ErrNotFound
	}
	if err != nil {
		return job.Job{}, fmt.Errorf("get job by idempotency: %w", err)
	}
	return j, nil
}

// List returns jobs filtered by status and/or type (empty = all) up to limit.
func (s *Store) List(ctx context.Context, status, jobType string, limit int) ([]job.Job, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 1000 {
		limit = 1000
	}

	var (
		conditions []string
		args       []any
	)

	if status != "" {
		conditions = append(conditions, "status=?")
		args = append(args, status)
	}
	if jobType != "" {
		conditions = append(conditions, "type=?")
		args = append(args, jobType)
	}

	query := `SELECT ` + jobColumns + ` FROM jobs`
	if len(conditions) > 0 {
		query += ` WHERE ` + strings.Join(conditions, ` AND `)
	}
	query += ` ORDER BY created DESC LIMIT ?`
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	defer rows.Close()

	out := make([]job.Job, 0, limit)
	for rows.Next() {
		j, scanErr := scanJob(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan job: %w", scanErr)
		}
		out = append(out, j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate jobs: %w", err)
	}
	return out, nil
}

// Recover returns jobs that were queued or running when the process stopped.
// Jobs left in the running state are treated as interrupted and reset to queued.
func (s *Store) Recover(ctx context.Context) ([]job.Job, error) {
	now := time.Now().UTC()
	if _, err := s.db.ExecContext(ctx,
		`UPDATE jobs SET status=?, updated=? WHERE status=?`,
		string(job.StatusQueued), now, string(job.StatusRunning),
	); err != nil {
		return nil, fmt.Errorf("reset running jobs: %w", err)
	}

	rows, err := s.db.QueryContext(ctx,
		`SELECT `+jobColumns+` FROM jobs WHERE status IN (?,?) ORDER BY created ASC`,
		string(job.StatusQueued), string(job.StatusRunning),
	)
	if err != nil {
		return nil, fmt.Errorf("select recoverable jobs: %w", err)
	}
	defer rows.Close()

	out := make([]job.Job, 0)
	for rows.Next() {
		j, scanErr := scanJob(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("scan job: %w", scanErr)
		}
		out = append(out, j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate recoverable jobs: %w", err)
	}
	return out, nil
}

// MarkRunning moves a job to running and increments its attempts.
// The attempt counter is only consumed for attempts that actually execute the
// handler. Jobs deferred by the circuit breaker (handler never ran) are rolled
// back via MarkDeferred, so the counter reflects real executions.
func (s *Store) MarkRunning(ctx context.Context, id string) error {
	return s.execOne(ctx,
		`UPDATE jobs SET status=?, attempts=attempts+1, updated=? WHERE id=?`,
		string(job.StatusRunning), time.Now().UTC(), id,
	)
}

// MarkDone marks a job as done.
func (s *Store) MarkDone(ctx context.Context, id string) error {
	return s.execOne(ctx,
		`UPDATE jobs SET status=?, updated=? WHERE id=?`,
		string(job.StatusDone), time.Now().UTC(), id,
	)
}

// MarkFailed marks a job as failed permanently.
func (s *Store) MarkFailed(ctx context.Context, id string) error {
	return s.execOne(ctx,
		`UPDATE jobs SET status=?, updated=? WHERE id=?`,
		string(job.StatusFailed), time.Now().UTC(), id,
	)
}

// MarkFailedOrRetry requeues the job for retry or marks it failed at the attempt limit.
func (s *Store) MarkFailedOrRetry(ctx context.Context, id string, nextRun time.Time, maxAttempts int) error {
	return s.execOne(ctx, `
		UPDATE jobs SET
			status = CASE WHEN attempts >= ? THEN ? ELSE ? END,
			next_run = CASE WHEN attempts >= ? THEN next_run ELSE ? END,
			updated = ?
		WHERE id = ?`,
		maxAttempts, string(job.StatusFailed), string(job.StatusQueued),
		maxAttempts, nextRun, time.Now().UTC(), id,
	)
}

// MarkDeferred requeues a job without consuming an attempt. It is used when the
// circuit breaker is open and the handler was not actually executed.
func (s *Store) MarkDeferred(ctx context.Context, id string, nextRun time.Time) error {
	return s.execOne(ctx, `
		UPDATE jobs SET
			status=?,
			attempts = CASE WHEN attempts > 0 THEN attempts - 1 ELSE 0 END,
			next_run=?,
			updated=?
		WHERE id=?`,
		string(job.StatusQueued), nextRun, time.Now().UTC(), id,
	)
}

// Ping checks that the database is reachable.
func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

// Close closes the underlying database handle.
func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) execOne(ctx context.Context, query string, args ...any) error {
	res, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("update job: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("rows affected: %w", err)
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// rowScanner is satisfied by both *sql.Row and *sql.Rows.
type rowScanner interface {
	Scan(dest ...any) error
}

func scanJob(sc rowScanner) (job.Job, error) {
	var (
		j       job.Job
		idem    sql.NullString
		payload string
		status  string
	)

	if err := sc.Scan(
		&j.ID,
		&idem,
		&j.Type,
		&payload,
		&status,
		&j.Attempts,
		&j.NextRun,
		&j.Created,
		&j.Updated,
	); err != nil {
		return job.Job{}, err
	}

	if payload == "" {
		payload = "{}"
	}
	j.IdempotencyKey = idem.String
	j.Payload = json.RawMessage(payload)
	j.Status = job.Status(status)
	return j, nil
}
