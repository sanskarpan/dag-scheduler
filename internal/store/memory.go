package store

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
)

type MemoryStore struct {
	mu         sync.RWMutex
	runs       map[string]*DagRun       // key: dagID+"/"+runID
	tasks      map[string]*TaskInstance // key: TaskInstanceKey.String()
	logs       map[string][]string      // key: TaskInstanceKey.String()
	deadLetter []*DeadLetterEntry
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		runs:  make(map[string]*DagRun),
		tasks: make(map[string]*TaskInstance),
		logs:  make(map[string][]string),
	}
}

func runKey(dagID, runID string) string { return dagID + "/" + runID }

func (m *MemoryStore) Ping() error { return nil }

func (m *MemoryStore) CreateDagRun(_ context.Context, run *DagRun) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := runKey(run.DagID, run.RunID)
	if _, exists := m.runs[k]; exists {
		return fmt.Errorf("dag run %s already exists", k)
	}
	cp := *run
	m.runs[k] = &cp
	return nil
}

func (m *MemoryStore) GetDagRun(_ context.Context, dagID, runID string) (*DagRun, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.runs[runKey(dagID, runID)]
	if !ok {
		return nil, fmt.Errorf("dag run %s/%s not found", dagID, runID)
	}
	cp := *r
	return &cp, nil
}

func (m *MemoryStore) ListActiveDagRuns(_ context.Context) ([]*DagRun, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*DagRun
	for _, r := range m.runs {
		if r.State == state.RunRunning || r.State == state.RunQueued {
			cp := *r
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (m *MemoryStore) ListDagRuns(_ context.Context, dagID string, limit int) ([]*DagRun, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*DagRun
	for _, r := range m.runs {
		if r.DagID == dagID {
			cp := *r
			out = append(out, &cp)
		}
	}
	// Sort descending by logical date before applying limit (Bug 41: map iteration is random).
	sort.Slice(out, func(i, j int) bool {
		return out[i].LogicalDate.After(out[j].LogicalDate)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryStore) CountActiveDagRuns(_ context.Context, dagID string) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for _, r := range m.runs {
		if r.DagID == dagID && (r.State == state.RunRunning || r.State == state.RunQueued) {
			count++
		}
	}
	return count, nil
}

func (m *MemoryStore) LatestDagRun(_ context.Context, dagID string) (*DagRun, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var latest *DagRun
	for _, r := range m.runs {
		if r.DagID != dagID {
			continue
		}
		if latest == nil || r.LogicalDate.After(latest.LogicalDate) {
			cp := *r
			latest = &cp
		}
	}
	return latest, nil
}

func (m *MemoryStore) UpdateDagRunState(_ context.Context, dagID, runID string, st state.RunState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.runs[runKey(dagID, runID)]
	if !ok {
		return fmt.Errorf("dag run not found")
	}
	r.State = st
	if st == state.RunSuccess || st == state.RunFailed {
		now := time.Now()
		r.EndedAt = &now
	}
	return nil
}

func (m *MemoryStore) CreateTaskInstances(_ context.Context, run *DagRun, d *dag.DAG) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, t := range d.Tasks {
		retries := 0
		if t.Retries != nil {
			retries = *t.Retries
		}
		retryDelay := 30 * time.Second
		if t.RetryDelay != nil {
			retryDelay = *t.RetryDelay
		}
		retryBackoff := false
		if t.RetryBackoff != nil {
			retryBackoff = *t.RetryBackoff
		}
		retryBackoffMax := 10 * time.Minute
		if t.RetryBackoffMax != nil {
			retryBackoffMax = *t.RetryBackoffMax
		}
		var execTimeout time.Duration
		if t.ExecutionTimeout != nil {
			execTimeout = *t.ExecutionTimeout
		}

		ti := &TaskInstance{
			TaskInstanceKey: TaskInstanceKey{
				DagID:     run.DagID,
				RunID:     run.RunID,
				TaskID:    t.TaskID,
				TryNumber: 0,
			},
			State:            state.StateNone,
			Operator:         t.Operator,
			Pool:             t.Pool,
			Priority:         t.Priority,
			MaxRetries:       retries,
			RetryDelay:       retryDelay,
			RetryBackoff:     retryBackoff,
			RetryBackoffMax:  retryBackoffMax,
			ExecutionTimeout: execTimeout,
			TriggerRule:      t.TriggerRule,
			DependsOnPast:    t.DependsOnPast,
			LogicalDate:      run.LogicalDate,
		}
		m.tasks[ti.Key().String()] = ti
	}
	return nil
}

func (m *MemoryStore) GetTaskInstance(_ context.Context, key TaskInstanceKey) (*TaskInstance, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ti, ok := m.tasks[key.String()]
	if !ok {
		return nil, fmt.Errorf("task instance %s not found", key)
	}
	cp := *ti
	return &cp, nil
}

func (m *MemoryStore) ListTaskInstances(_ context.Context, dagID, runID string) ([]*TaskInstance, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*TaskInstance
	for _, ti := range m.tasks {
		if ti.DagID == dagID && ti.RunID == runID {
			cp := *ti
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (m *MemoryStore) ListScheduledTaskInstances(_ context.Context, limit int) ([]*TaskInstance, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*TaskInstance
	for _, ti := range m.tasks {
		if ti.State == state.StateScheduled {
			cp := *ti
			out = append(out, &cp)
		}
	}
	// Sort by priority DESC, then LogicalDate ASC for determinism.
	// Map iteration in Go is random, so we must collect ALL scheduled tasks
	// before slicing to avoid skipping higher-priority tasks.
	sort.Slice(out, func(i, j int) bool {
		if out[i].Priority != out[j].Priority {
			return out[i].Priority > out[j].Priority
		}
		return out[i].LogicalDate.Before(out[j].LogicalDate)
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *MemoryStore) ListTasksReadyForRetry(_ context.Context, now time.Time) ([]*TaskInstance, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*TaskInstance
	for _, ti := range m.tasks {
		if ti.NextRetryAt != nil && !ti.NextRetryAt.After(now) {
			if ti.State == state.StateUpForRetry || ti.State == state.StateUpForReschedule {
				cp := *ti
				out = append(out, &cp)
			}
		}
	}
	return out, nil
}

func (m *MemoryStore) ListStuckQueuedTasks(_ context.Context, timeout time.Duration) ([]*TaskInstance, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cutoff := time.Now().Add(-timeout)
	var out []*TaskInstance
	for _, ti := range m.tasks {
		if ti.State == state.StateQueued && ti.QueuedAt != nil && ti.QueuedAt.Before(cutoff) {
			cp := *ti
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (m *MemoryStore) ListTimedOutRunningTasks(_ context.Context) ([]*TaskInstance, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	now := time.Now()
	var out []*TaskInstance
	for _, ti := range m.tasks {
		if ti.State == state.StateRunning && ti.ExecutionTimeout > 0 && ti.StartedAt != nil {
			if now.After(ti.StartedAt.Add(ti.ExecutionTimeout)) {
				cp := *ti
				out = append(out, &cp)
			}
		}
	}
	return out, nil
}

func (m *MemoryStore) ListStuckRescheduleTasks(_ context.Context, timeout time.Duration) ([]*TaskInstance, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cutoff := time.Now().Add(-timeout)
	var out []*TaskInstance
	for _, ti := range m.tasks {
		if ti.State == state.StateUpForReschedule && ti.StartedAt != nil && ti.StartedAt.Before(cutoff) {
			cp := *ti
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (m *MemoryStore) TransitionTask(_ context.Context, key TaskInstanceKey, to state.TaskState, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ti, ok := m.tasks[key.String()]
	if !ok {
		return fmt.Errorf("task instance %s not found", key)
	}
	if !state.CanTransition(ti.State, to) {
		return fmt.Errorf("invalid transition %s -> %s for task %s", ti.State, to, key)
	}
	now := time.Now()
	ti.State = to
	ti.Reason = reason

	switch to {
	case state.StateQueued:
		ti.QueuedAt = &now
	case state.StateRunning:
		ti.StartedAt = &now
	case state.StateSuccess, state.StateFailed, state.StateUpstreamFailed, state.StateSkipped:
		ti.EndedAt = &now
		if ti.StartedAt != nil {
			ti.Duration = now.Sub(*ti.StartedAt).Milliseconds()
		}
	case state.StateUpForRetry:
		// Remove the old key, increment TryNumber, and re-insert under the new key
		// so that subsequent lookups by ti.Key() succeed.
		delete(m.tasks, key.String())
		ti.TryNumber++
		m.tasks[ti.Key().String()] = ti
	}
	return nil
}

func (m *MemoryStore) CountRunningOrQueued(_ context.Context) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for _, ti := range m.tasks {
		if ti.State == state.StateRunning || ti.State == state.StateQueued {
			count++
		}
	}
	return count
}

func (m *MemoryStore) CountRunningTasksInDag(_ context.Context, dagID string) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for _, ti := range m.tasks {
		if ti.DagID == dagID && (ti.State == state.StateRunning || ti.State == state.StateQueued) {
			count++
		}
	}
	return count, nil
}

func (m *MemoryStore) PreviousRunTaskSucceeded(_ context.Context, dagID, taskID string, before time.Time) (bool, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	for _, ti := range m.tasks {
		if ti.DagID == dagID && ti.TaskID == taskID && ti.LogicalDate.Before(before) {
			if ti.State == state.StateSuccess {
				return true, nil
			}
		}
	}
	return false, nil
}

func (m *MemoryStore) SetNextRetryAt(_ context.Context, key TaskInstanceKey, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ti, ok := m.tasks[key.String()]
	if !ok {
		return fmt.Errorf("task instance %s not found", key)
	}
	ti.NextRetryAt = &at
	return nil
}

func (m *MemoryStore) AppendLog(_ context.Context, key TaskInstanceKey, line string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := key.String()
	m.logs[k] = append(m.logs[k], line)
	return nil
}

func (m *MemoryStore) GetLogs(_ context.Context, key TaskInstanceKey) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.logs[key.String()], nil
}

func (m *MemoryStore) PushToDeadLetter(_ context.Context, key TaskInstanceKey, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deadLetter = append(m.deadLetter, &DeadLetterEntry{
		Key:       key,
		Reason:    reason,
		CreatedAt: time.Now(),
	})
	return nil
}

func (m *MemoryStore) ListDeadLetter(_ context.Context) ([]*DeadLetterEntry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]*DeadLetterEntry, len(m.deadLetter))
	copy(out, m.deadLetter)
	return out, nil
}

func (m *MemoryStore) ReplayDeadLetter(_ context.Context, key TaskInstanceKey) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, e := range m.deadLetter {
		if e.Key == key {
			m.deadLetter = append(m.deadLetter[:i], m.deadLetter[i+1:]...)
			return nil
		}
	}
	return fmt.Errorf("dead letter entry %s not found", key)
}

// ResetTaskInstance forcibly resets a single task instance back to StateNone,
// bypassing the normal state-machine guard. All higher-try-number copies of the
// task are removed and a fresh try-0 entry is written in their place, preserving
// the original task definition fields (operator, pool, retries, etc.).
func (m *MemoryStore) ResetTaskInstance(_ context.Context, key TaskInstanceKey) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Find all entries for this task (any TryNumber) and collect the first as template.
	var template *TaskInstance
	var toDelete []string
	for k, ti := range m.tasks {
		if ti.DagID == key.DagID && ti.RunID == key.RunID && ti.TaskID == key.TaskID {
			toDelete = append(toDelete, k)
			if template == nil {
				cp := *ti
				template = &cp
			}
		}
	}
	if template == nil {
		return fmt.Errorf("task instance %s not found", key)
	}

	// Remove all existing entries for this task.
	for _, k := range toDelete {
		delete(m.tasks, k)
	}

	// Re-insert as a fresh try-0 entry, preserving task definition fields.
	template.TryNumber = 0
	template.State = state.StateNone
	template.Reason = "cleared"
	template.QueuedAt = nil
	template.StartedAt = nil
	template.EndedAt = nil
	template.NextRetryAt = nil
	template.Duration = 0
	template.WorkerID = ""
	newKey := TaskInstanceKey{DagID: key.DagID, RunID: key.RunID, TaskID: key.TaskID, TryNumber: 0}
	template.TaskInstanceKey = newKey
	m.tasks[newKey.String()] = template
	return nil
}

// ResetTaskInstances forcibly sets all task instances for a run back to
// StateNone, bypassing the normal state-machine guard. This also deletes any
// higher-try-number copies that were created during retry cycles so that only
// try-0 entries exist after the reset.
func (m *MemoryStore) ResetTaskInstances(_ context.Context, dagID, runID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Collect all keys for this run grouped by taskID so we can keep only one.
	type entry struct {
		key string
		ti  *TaskInstance
	}
	byTask := map[string][]entry{}
	for k, ti := range m.tasks {
		if ti.DagID == dagID && ti.RunID == runID {
			byTask[ti.TaskID] = append(byTask[ti.TaskID], entry{k, ti})
		}
	}

	for _, entries := range byTask {
		// Remove all entries for this task from the map.
		for _, e := range entries {
			delete(m.tasks, e.key)
		}
		// Pick any entry (they all share the same task definition) and reset.
		ti := *entries[0].ti
		ti.TryNumber = 0
		ti.State = state.StateNone
		ti.Reason = "cleared"
		ti.QueuedAt = nil
		ti.StartedAt = nil
		ti.EndedAt = nil
		ti.NextRetryAt = nil
		ti.Duration = 0
		ti.WorkerID = ""
		// Re-insert under the canonical try-0 key.
		newKey := TaskInstanceKey{DagID: dagID, RunID: runID, TaskID: ti.TaskID, TryNumber: 0}
		ti.TaskInstanceKey = newKey
		cp := ti
		m.tasks[newKey.String()] = &cp
	}
	return nil
}
