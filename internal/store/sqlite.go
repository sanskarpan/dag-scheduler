package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
)

// SQLiteStore is a persistent MetadataStore backed by SQLite.
// It uses modernc.org/sqlite (pure-Go, no CGo required).
type SQLiteStore struct {
	db *sql.DB
	mu sync.Mutex // serialize writes on the same connection pool
}

// NewSQLiteStore opens (or creates) a SQLite database at path and applies
// the schema migrations. Use ":memory:" for an in-memory database.
func NewSQLiteStore(path string) (*SQLiteStore, error) {
	db, err := sql.Open("sqlite", path+"?_journal_mode=WAL&_busy_timeout=5000&_foreign_keys=on")
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1) // SQLite: single writer
	db.SetMaxIdleConns(1)
	s := &SQLiteStore{db: db}
	if err := s.migrate(); err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return s, nil
}

func (s *SQLiteStore) Close() error { return s.db.Close() }

func (s *SQLiteStore) Ping() error { return s.db.Ping() }

// schemaVersion is incremented whenever a new migration is added.
// PRAGMA user_version stores this value in the database file header.
const schemaVersion = 2

// migrations is an ordered list of SQL DDL statements, one per schema version.
// Index i applies when upgrading from version i to version i+1.
var migrations = []string{
	// v0 → v1: initial schema
	`CREATE TABLE IF NOT EXISTS dag_runs (
    dag_id       TEXT NOT NULL,
    run_id       TEXT NOT NULL,
    logical_date TEXT NOT NULL,
    state        TEXT NOT NULL DEFAULT 'running',
    run_type     TEXT NOT NULL DEFAULT 'manual',
    started_at   TEXT,
    ended_at     TEXT,
    conf         TEXT,
    PRIMARY KEY (dag_id, run_id)
);
CREATE TABLE IF NOT EXISTS task_instances (
    dag_id            TEXT NOT NULL,
    run_id            TEXT NOT NULL,
    task_id           TEXT NOT NULL,
    try_number        INTEGER NOT NULL DEFAULT 0,
    state             TEXT NOT NULL DEFAULT 'none',
    operator          TEXT NOT NULL DEFAULT '',
    pool              TEXT NOT NULL DEFAULT 'default',
    priority          INTEGER NOT NULL DEFAULT 1,
    queued_at         TEXT,
    started_at        TEXT,
    ended_at          TEXT,
    duration          INTEGER NOT NULL DEFAULT 0,
    next_retry_at     TEXT,
    max_retries       INTEGER NOT NULL DEFAULT 0,
    retry_delay       INTEGER NOT NULL DEFAULT 30,
    retry_backoff     INTEGER NOT NULL DEFAULT 0,
    retry_backoff_max INTEGER NOT NULL DEFAULT 600,
    execution_timeout INTEGER NOT NULL DEFAULT 0,
    reason            TEXT,
    PRIMARY KEY (dag_id, run_id, task_id)
);
CREATE INDEX IF NOT EXISTS idx_ti_state ON task_instances(state);
CREATE INDEX IF NOT EXISTS idx_ti_next_retry ON task_instances(next_retry_at);
CREATE INDEX IF NOT EXISTS idx_runs_dag_state ON dag_runs(dag_id, state);
CREATE TABLE IF NOT EXISTS task_logs (
    dag_id  TEXT NOT NULL,
    run_id  TEXT NOT NULL,
    task_id TEXT NOT NULL,
    seq     INTEGER NOT NULL,
    line    TEXT NOT NULL,
    PRIMARY KEY (dag_id, run_id, task_id, seq)
);
CREATE TABLE IF NOT EXISTS dead_letter (
    dag_id     TEXT NOT NULL,
    run_id     TEXT NOT NULL,
    task_id    TEXT NOT NULL,
    try_number INTEGER NOT NULL DEFAULT 0,
    reason     TEXT NOT NULL,
    pushed_at  TEXT NOT NULL,
    PRIMARY KEY (dag_id, run_id, task_id)
);`,
	// v1 → v2: add worker_id column to task_instances
	`ALTER TABLE task_instances ADD COLUMN worker_id TEXT NOT NULL DEFAULT '';`,
}

func (s *SQLiteStore) migrate() error {
	var currentVersion int
	if err := s.db.QueryRow(`PRAGMA user_version`).Scan(&currentVersion); err != nil {
		return fmt.Errorf("read schema version: %w", err)
	}

	for v := currentVersion; v < schemaVersion; v++ {
		tx, err := s.db.Begin()
		if err != nil {
			return fmt.Errorf("begin migration v%d: %w", v+1, err)
		}
		if _, err := tx.Exec(migrations[v]); err != nil {
			tx.Rollback() //nolint:errcheck
			return fmt.Errorf("apply migration v%d: %w", v+1, err)
		}
		// PRAGMA user_version cannot be set inside a transaction with a bound
		// parameter, so we use a formatted string (safe: v is an int literal).
		if _, err := tx.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, v+1)); err != nil {
			tx.Rollback() //nolint:errcheck
			return fmt.Errorf("bump schema version to %d: %w", v+1, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit migration v%d: %w", v+1, err)
		}
	}
	return nil
}

// ── DagRun ────────────────────────────────────────────────────────────────────

func (s *SQLiteStore) CreateDagRun(_ context.Context, run *DagRun) error {
	conf, _ := json.Marshal(run.Conf)
	// INSERT OR IGNORE: silently skip if the run already exists (catchup restart safety — Bug 20)
	_, err := s.db.Exec(`
		INSERT OR IGNORE INTO dag_runs (dag_id, run_id, logical_date, state, run_type, started_at, conf)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		run.DagID, run.RunID,
		run.LogicalDate.UTC().Format(time.RFC3339Nano),
		string(run.State), string(run.RunType),
		nullTime(run.StartedAt), string(conf),
	)
	return err
}

func (s *SQLiteStore) GetDagRun(_ context.Context, dagID, runID string) (*DagRun, error) {
	row := s.db.QueryRow(`SELECT dag_id,run_id,logical_date,state,run_type,started_at,ended_at,conf
	    FROM dag_runs WHERE dag_id=? AND run_id=?`, dagID, runID)
	return scanRun(row)
}

func (s *SQLiteStore) ListActiveDagRuns(_ context.Context) ([]*DagRun, error) {
	rows, err := s.db.Query(`SELECT dag_id,run_id,logical_date,state,run_type,started_at,ended_at,conf
	    FROM dag_runs WHERE state=?`, string(state.RunRunning))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanRuns(rows)
}

func (s *SQLiteStore) ListDagRuns(_ context.Context, dagID string, limit int) ([]*DagRun, error) {
	rows, err := s.db.Query(`SELECT dag_id,run_id,logical_date,state,run_type,started_at,ended_at,conf
	    FROM dag_runs WHERE dag_id=? ORDER BY logical_date DESC LIMIT ?`, dagID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanRuns(rows)
}

func (s *SQLiteStore) CountActiveDagRuns(_ context.Context, dagID string) (int, error) {
	var n int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM dag_runs WHERE dag_id=? AND state=?`,
		dagID, string(state.RunRunning)).Scan(&n)
	return n, err
}

func (s *SQLiteStore) LatestDagRun(_ context.Context, dagID string) (*DagRun, error) {
	// Return (nil, nil) when no runs exist — not an error — so the scheduler can
	// start from start_date. Bug 9: scanRun returned an error for sql.ErrNoRows.
	var r DagRun
	var logStr, st, runType string
	var startStr, endStr, confStr sql.NullString
	err := s.db.QueryRow(`SELECT dag_id,run_id,logical_date,state,run_type,started_at,ended_at,conf
	    FROM dag_runs WHERE dag_id=? ORDER BY logical_date DESC LIMIT 1`, dagID).
		Scan(&r.DagID, &r.RunID, &logStr, &st, &runType, &startStr, &endStr, &confStr)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	r.State = state.RunState(st)
	r.RunType = RunType(runType)
	r.LogicalDate, _ = time.Parse(time.RFC3339Nano, logStr)
	r.StartedAt, _ = time.Parse(time.RFC3339Nano, startStr.String)
	r.EndedAt = parseOptTime(endStr.String)
	if confStr.Valid {
		_ = json.Unmarshal([]byte(confStr.String), &r.Conf) //nolint:errcheck
	}
	return &r, nil
}

func (s *SQLiteStore) UpdateDagRunState(_ context.Context, dagID, runID string, st state.RunState) error {
	ended := ""
	if st == state.RunSuccess || st == state.RunFailed {
		ended = time.Now().UTC().Format(time.RFC3339Nano)
	}
	_, err := s.db.Exec(`UPDATE dag_runs SET state=?, ended_at=? WHERE dag_id=? AND run_id=?`,
		string(st), ended, dagID, runID)
	return err
}

// ── TaskInstance ──────────────────────────────────────────────────────────────

func (s *SQLiteStore) CreateTaskInstances(_ context.Context, run *DagRun, d *dag.DAG) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck
	stmt, err := tx.Prepare(`INSERT INTO task_instances
	    (dag_id,run_id,task_id,state,operator,pool,priority,max_retries,retry_delay,retry_backoff,retry_backoff_max,execution_timeout)
	    VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, t := range d.Tasks {
		pool := t.Pool
		if pool == "" {
			pool = "default"
		}
		retries := 0
		if t.Retries != nil {
			retries = *t.Retries
		}
		retryDelay := 30
		if t.RetryDelay != nil {
			retryDelay = int(t.RetryDelay.Seconds())
		}
		retryBackoffMax := 600
		if t.RetryBackoffMax != nil {
			retryBackoffMax = int(t.RetryBackoffMax.Seconds())
		}
		execTimeout := 0
		if t.ExecutionTimeout != nil {
			execTimeout = int(t.ExecutionTimeout.Seconds())
		}
		rb := 0
		if t.RetryBackoff != nil && *t.RetryBackoff {
			rb = 1
		}
		_, err = stmt.Exec(
			run.DagID, run.RunID, t.TaskID,
			string(state.StateNone), string(t.Operator),
			pool, t.Priority,
			retries, retryDelay,
			rb, retryBackoffMax, execTimeout,
		)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *SQLiteStore) GetTaskInstance(_ context.Context, key TaskInstanceKey) (*TaskInstance, error) {
	row := s.db.QueryRow(`SELECT * FROM task_instances WHERE dag_id=? AND run_id=? AND task_id=?`,
		key.DagID, key.RunID, key.TaskID)
	return scanTI(row)
}

func (s *SQLiteStore) ListTaskInstances(_ context.Context, dagID, runID string) ([]*TaskInstance, error) {
	rows, err := s.db.Query(`SELECT * FROM task_instances WHERE dag_id=? AND run_id=? ORDER BY task_id`,
		dagID, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTIs(rows)
}

func (s *SQLiteStore) ListScheduledTaskInstances(_ context.Context, limit int) ([]*TaskInstance, error) {
	rows, err := s.db.Query(`SELECT * FROM task_instances WHERE state=? ORDER BY priority DESC, task_id LIMIT ?`,
		string(state.StateScheduled), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTIs(rows)
}

func (s *SQLiteStore) ListTasksReadyForRetry(_ context.Context, now time.Time) ([]*TaskInstance, error) {
	// Bug 13: include up_for_reschedule so sensor reschedule timers fire in SQLite mode.
	rows, err := s.db.Query(
		`SELECT * FROM task_instances WHERE state IN (?,?) AND next_retry_at<=?`,
		string(state.StateUpForRetry), string(state.StateUpForReschedule),
		now.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTIs(rows)
}

func (s *SQLiteStore) ListStuckQueuedTasks(_ context.Context, timeout time.Duration) ([]*TaskInstance, error) {
	cutoff := time.Now().Add(-timeout).UTC().Format(time.RFC3339Nano)
	rows, err := s.db.Query(`SELECT * FROM task_instances WHERE state=? AND queued_at<=?`,
		string(state.StateQueued), cutoff)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTIs(rows)
}

func (s *SQLiteStore) ListTimedOutRunningTasks(_ context.Context) ([]*TaskInstance, error) {
	rows, err := s.db.Query(`SELECT * FROM task_instances WHERE state=? AND execution_timeout>0 AND started_at IS NOT NULL
	    AND CAST((julianday('now') - julianday(started_at)) * 86400 AS INTEGER) >= execution_timeout`,
		string(state.StateRunning))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTIs(rows)
}

func (s *SQLiteStore) ListStuckRescheduleTasks(_ context.Context, timeout time.Duration) ([]*TaskInstance, error) {
	cutoff := time.Now().Add(-timeout).UTC().Format(time.RFC3339Nano)
	rows, err := s.db.Query(`SELECT * FROM task_instances WHERE state=? AND started_at<=?`,
		string(state.StateUpForReschedule), cutoff)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanTIs(rows)
}

func (s *SQLiteStore) TransitionTask(_ context.Context, key TaskInstanceKey, to state.TaskState, reason string) error {
	// Enforce state machine (Bug 4) + parameterized timestamps (Bug 3) +
	// try_number increment on retry (Bug 12) — all in one atomic transaction.
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck

	var currentStr string
	if err := tx.QueryRow(
		`SELECT state FROM task_instances WHERE dag_id=? AND run_id=? AND task_id=?`,
		key.DagID, key.RunID, key.TaskID,
	).Scan(&currentStr); err != nil {
		return err
	}
	if !state.CanTransition(state.TaskState(currentStr), to) {
		return fmt.Errorf("invalid state transition %s -> %s for %s", currentStr, to, key.String())
	}

	now := time.Now().UTC().Format(time.RFC3339Nano)
	switch to {
	case state.StateQueued:
		_, err = tx.Exec(
			`UPDATE task_instances SET state=?, reason=?, queued_at=? WHERE dag_id=? AND run_id=? AND task_id=?`,
			string(to), reason, now, key.DagID, key.RunID, key.TaskID)
	case state.StateRunning:
		_, err = tx.Exec(
			`UPDATE task_instances SET state=?, reason=?, started_at=? WHERE dag_id=? AND run_id=? AND task_id=?`,
			string(to), reason, now, key.DagID, key.RunID, key.TaskID)
	case state.StateUpForRetry:
		// Increment try_number so exponential backoff sees the correct attempt (Bug 12).
		_, err = tx.Exec(
			`UPDATE task_instances SET state=?, reason=?, ended_at=?, try_number=try_number+1 WHERE dag_id=? AND run_id=? AND task_id=?`,
			string(to), reason, now, key.DagID, key.RunID, key.TaskID)
	default:
		if to.IsTerminal() {
			_, err = tx.Exec(
				`UPDATE task_instances SET state=?, reason=?, ended_at=? WHERE dag_id=? AND run_id=? AND task_id=?`,
				string(to), reason, now, key.DagID, key.RunID, key.TaskID)
		} else {
			_, err = tx.Exec(
				`UPDATE task_instances SET state=?, reason=? WHERE dag_id=? AND run_id=? AND task_id=?`,
				string(to), reason, key.DagID, key.RunID, key.TaskID)
		}
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLiteStore) CountRunningOrQueued(_ context.Context) int {
	var n int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM task_instances WHERE state IN (?,?)`,
		string(state.StateRunning), string(state.StateQueued)).Scan(&n)
	return n
}

func (s *SQLiteStore) CountRunningTasksInDag(_ context.Context, dagID string) (int, error) {
	var n int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM task_instances WHERE dag_id=? AND state IN (?,?)`,
		dagID, string(state.StateRunning), string(state.StateQueued)).Scan(&n)
	return n, err
}

func (s *SQLiteStore) PreviousRunTaskSucceeded(_ context.Context, dagID, taskID string, before time.Time) (bool, error) {
	var n int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM task_instances ti
	    JOIN dag_runs dr ON ti.dag_id=dr.dag_id AND ti.run_id=dr.run_id
	    WHERE ti.dag_id=? AND ti.task_id=? AND ti.state=? AND dr.logical_date<?`,
		dagID, taskID, string(state.StateSuccess),
		before.UTC().Format(time.RFC3339Nano)).Scan(&n)
	return n > 0, err
}

func (s *SQLiteStore) SetNextRetryAt(_ context.Context, key TaskInstanceKey, at time.Time) error {
	_, err := s.db.Exec(`UPDATE task_instances SET next_retry_at=? WHERE dag_id=? AND run_id=? AND task_id=?`,
		at.UTC().Format(time.RFC3339Nano), key.DagID, key.RunID, key.TaskID)
	return err
}

// ── Logs ──────────────────────────────────────────────────────────────────────

func (s *SQLiteStore) AppendLog(_ context.Context, key TaskInstanceKey, line string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var seq int
	_ = s.db.QueryRow(`SELECT COALESCE(MAX(seq)+1,0) FROM task_logs WHERE dag_id=? AND run_id=? AND task_id=?`,
		key.DagID, key.RunID, key.TaskID).Scan(&seq)
	_, err := s.db.Exec(`INSERT INTO task_logs (dag_id,run_id,task_id,seq,line) VALUES (?,?,?,?,?)`,
		key.DagID, key.RunID, key.TaskID, seq, line)
	return err
}

func (s *SQLiteStore) GetLogs(_ context.Context, key TaskInstanceKey) ([]string, error) {
	rows, err := s.db.Query(`SELECT line FROM task_logs WHERE dag_id=? AND run_id=? AND task_id=? ORDER BY seq`,
		key.DagID, key.RunID, key.TaskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var l string
		if err := rows.Scan(&l); err != nil {
			return nil, err
		}
		lines = append(lines, l)
	}
	return lines, rows.Err()
}

// ── Dead Letter ───────────────────────────────────────────────────────────────

func (s *SQLiteStore) PushToDeadLetter(_ context.Context, key TaskInstanceKey, reason string) error {
	_, err := s.db.Exec(`INSERT OR REPLACE INTO dead_letter (dag_id,run_id,task_id,try_number,reason,pushed_at)
	    VALUES (?,?,?,?,?,?)`,
		key.DagID, key.RunID, key.TaskID, key.TryNumber, reason,
		time.Now().UTC().Format(time.RFC3339Nano))
	return err
}

func (s *SQLiteStore) ListDeadLetter(_ context.Context) ([]*DeadLetterEntry, error) {
	rows, err := s.db.Query(`SELECT dag_id,run_id,task_id,try_number,reason,pushed_at FROM dead_letter ORDER BY pushed_at DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*DeadLetterEntry
	for rows.Next() {
		var e DeadLetterEntry
		var pushStr string
		if err := rows.Scan(&e.Key.DagID, &e.Key.RunID, &e.Key.TaskID, &e.Key.TryNumber, &e.Reason, &pushStr); err != nil {
			return nil, err
		}
		e.CreatedAt, _ = time.Parse(time.RFC3339Nano, pushStr)
		out = append(out, &e)
	}
	return out, rows.Err()
}

func (s *SQLiteStore) ReplayDeadLetter(_ context.Context, key TaskInstanceKey) error {
	res, err := s.db.Exec(`DELETE FROM dead_letter WHERE dag_id=? AND run_id=? AND task_id=?`,
		key.DagID, key.RunID, key.TaskID)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("dead letter entry not found: %s", key.String())
	}
	return nil
}

// ── Reset ─────────────────────────────────────────────────────────────────────

func (s *SQLiteStore) ResetTaskInstances(_ context.Context, dagID, runID string) error {
	_, err := s.db.Exec(`UPDATE task_instances
	    SET state=?, queued_at=NULL, started_at=NULL, ended_at=NULL, reason=NULL, next_retry_at=NULL, try_number=0
	    WHERE dag_id=? AND run_id=?`,
		string(state.StateNone), dagID, runID)
	return err
}

func (s *SQLiteStore) ResetTaskInstance(_ context.Context, key TaskInstanceKey) error {
	_, err := s.db.Exec(`UPDATE task_instances
	    SET state=?, queued_at=NULL, started_at=NULL, ended_at=NULL, reason=NULL, next_retry_at=NULL, try_number=0
	    WHERE dag_id=? AND run_id=? AND task_id=?`,
		string(state.StateNone), key.DagID, key.RunID, key.TaskID)
	return err
}

// ── Helpers ───────────────────────────────────────────────────────────────────

func nullTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339Nano)
}

func parseOptTime(s string) *time.Time {
	if s == "" {
		return nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return nil
	}
	return &t
}

func scanRun(row *sql.Row) (*DagRun, error) {
	var r DagRun
	var logStr, st, runType string
	var startStr, endStr, confStr sql.NullString
	err := row.Scan(&r.DagID, &r.RunID, &logStr, &st, &runType, &startStr, &endStr, &confStr)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("dag run not found")
	}
	if err != nil {
		return nil, err
	}
	r.State = state.RunState(st)
	r.RunType = RunType(runType)
	r.LogicalDate, _ = time.Parse(time.RFC3339Nano, logStr)
	r.StartedAt, _ = time.Parse(time.RFC3339Nano, startStr.String)
	r.EndedAt = parseOptTime(endStr.String)
	if confStr.Valid {
		_ = json.Unmarshal([]byte(confStr.String), &r.Conf)
	}
	return &r, nil
}

func scanRuns(rows *sql.Rows) ([]*DagRun, error) {
	var out []*DagRun
	for rows.Next() {
		var r DagRun
		var logStr, st, runType string
		var startStr, endStr, confStr sql.NullString
		if err := rows.Scan(&r.DagID, &r.RunID, &logStr, &st, &runType, &startStr, &endStr, &confStr); err != nil {
			return nil, err
		}
		r.State = state.RunState(st)
		r.RunType = RunType(runType)
		r.LogicalDate, _ = time.Parse(time.RFC3339Nano, logStr)
		r.StartedAt, _ = time.Parse(time.RFC3339Nano, startStr.String)
		r.EndedAt = parseOptTime(endStr.String)
		if confStr.Valid {
			_ = json.Unmarshal([]byte(confStr.String), &r.Conf)
		}
		out = append(out, &r)
	}
	return out, rows.Err()
}

func scanTI(row *sql.Row) (*TaskInstance, error) {
	var ti TaskInstance
	var st string
	var queuedStr, startStr, endStr, retryStr, reason sql.NullString
	var retryDelaySec, retryBackoff, retryBackoffMaxSec, execTimeout int
	err := row.Scan(
		&ti.DagID, &ti.RunID, &ti.TaskID, &ti.TryNumber, &st,
		&ti.Operator, &ti.Pool, &ti.Priority,
		&queuedStr, &startStr, &endStr, &ti.Duration,
		&retryStr, &ti.MaxRetries,
		&retryDelaySec, &retryBackoff, &retryBackoffMaxSec, &execTimeout,
		&reason, &ti.WorkerID,
	)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("task instance not found")
	}
	if err != nil {
		return nil, err
	}
	ti.State = state.TaskState(st)
	ti.RetryBackoff = retryBackoff == 1
	ti.RetryDelay = time.Duration(retryDelaySec) * time.Second
	ti.RetryBackoffMax = time.Duration(retryBackoffMaxSec) * time.Second
	ti.ExecutionTimeout = time.Duration(execTimeout) * time.Second
	ti.QueuedAt = parseOptTime(queuedStr.String)
	ti.StartedAt = parseOptTime(startStr.String)
	ti.EndedAt = parseOptTime(endStr.String)
	ti.NextRetryAt = parseOptTime(retryStr.String)
	ti.Reason = reason.String
	return &ti, nil
}

func scanTIs(rows *sql.Rows) ([]*TaskInstance, error) {
	var out []*TaskInstance
	for rows.Next() {
		var ti TaskInstance
		var st string
		var queuedStr, startStr, endStr, retryStr, reason sql.NullString
		var retryDelaySec, retryBackoff, retryBackoffMaxSec, execTimeout int
		if err := rows.Scan(
			&ti.DagID, &ti.RunID, &ti.TaskID, &ti.TryNumber, &st,
			&ti.Operator, &ti.Pool, &ti.Priority,
			&queuedStr, &startStr, &endStr, &ti.Duration,
			&retryStr, &ti.MaxRetries,
			&retryDelaySec, &retryBackoff, &retryBackoffMaxSec, &execTimeout,
			&reason, &ti.WorkerID,
		); err != nil {
			return nil, err
		}
		ti.State = state.TaskState(st)
		ti.RetryBackoff = retryBackoff == 1
		ti.RetryDelay = time.Duration(retryDelaySec) * time.Second
		ti.RetryBackoffMax = time.Duration(retryBackoffMaxSec) * time.Second
		ti.ExecutionTimeout = time.Duration(execTimeout) * time.Second
		ti.QueuedAt = parseOptTime(queuedStr.String)
		ti.StartedAt = parseOptTime(startStr.String)
		ti.EndedAt = parseOptTime(endStr.String)
		ti.NextRetryAt = parseOptTime(retryStr.String)
		ti.Reason = reason.String
		out = append(out, &ti)
	}
	return out, rows.Err()
}
