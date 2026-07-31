package store

import (
	"context"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
)

type MetadataStore interface {
	// Ping verifies the store is reachable and healthy.
	Ping() error

	CreateDagRun(ctx context.Context, run *DagRun) error
	GetDagRun(ctx context.Context, dagID, runID string) (*DagRun, error)
	ListActiveDagRuns(ctx context.Context) ([]*DagRun, error)
	ListDagRuns(ctx context.Context, dagID string, limit int) ([]*DagRun, error)
	CountActiveDagRuns(ctx context.Context, dagID string) (int, error)
	LatestDagRun(ctx context.Context, dagID string) (*DagRun, error)
	UpdateDagRunState(ctx context.Context, dagID, runID string, st state.RunState) error

	CreateTaskInstances(ctx context.Context, run *DagRun, d *dag.DAG) error
	GetTaskInstance(ctx context.Context, key TaskInstanceKey) (*TaskInstance, error)
	ListTaskInstances(ctx context.Context, dagID, runID string) ([]*TaskInstance, error)
	ListScheduledTaskInstances(ctx context.Context, limit int) ([]*TaskInstance, error)
	ListTasksReadyForRetry(ctx context.Context, now time.Time) ([]*TaskInstance, error)
	ListStuckQueuedTasks(ctx context.Context, timeout time.Duration) ([]*TaskInstance, error)
	ListTimedOutRunningTasks(ctx context.Context) ([]*TaskInstance, error)
	ListStuckRescheduleTasks(ctx context.Context, timeout time.Duration) ([]*TaskInstance, error)
	TransitionTask(ctx context.Context, key TaskInstanceKey, to state.TaskState, reason string) error
	CountRunningOrQueued(ctx context.Context) int
	CountRunningTasksInDag(ctx context.Context, dagID string) (int, error)
	PreviousRunTaskSucceeded(ctx context.Context, dagID, taskID string, before time.Time) (bool, error)
	SetNextRetryAt(ctx context.Context, key TaskInstanceKey, at time.Time) error

	AppendLog(ctx context.Context, key TaskInstanceKey, line string) error
	GetLogs(ctx context.Context, key TaskInstanceKey) ([]string, error)

	PushToDeadLetter(ctx context.Context, key TaskInstanceKey, reason string) error
	ListDeadLetter(ctx context.Context) ([]*DeadLetterEntry, error)
	ReplayDeadLetter(ctx context.Context, key TaskInstanceKey) error

	// ResetTaskInstances forcibly resets all task instances for a run back to
	// StateNone, bypassing the normal state-machine transition guard. This is
	// needed by clearRun so that the scheduler will re-evaluate and re-schedule
	// every task in the run from scratch.
	ResetTaskInstances(ctx context.Context, dagID, runID string) error

	// ResetTaskInstance forcibly resets a single task instance back to
	// StateNone, bypassing the normal state-machine transition guard. Only the
	// targeted task is affected; all other task instances in the run are left
	// unchanged.
	ResetTaskInstance(ctx context.Context, key TaskInstanceKey) error
}
