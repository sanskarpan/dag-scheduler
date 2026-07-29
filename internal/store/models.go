package store

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
)

type DagRun struct {
	RunID       string
	DagID       string
	LogicalDate time.Time
	State       state.RunState
	RunType     RunType
	StartedAt   time.Time
	EndedAt     *time.Time
	Conf        map[string]any
}

type RunType string

const (
	RunTypeScheduled RunType = "scheduled"
	RunTypeManual    RunType = "manual"
	RunTypeBackfill  RunType = "backfill"
)

type TaskInstanceKey struct {
	DagID     string
	RunID     string
	TaskID    string
	TryNumber int
}

func (k TaskInstanceKey) String() string {
	return fmt.Sprintf("%s/%s/%s/%d", k.DagID, k.RunID, k.TaskID, k.TryNumber)
}

func ParseTaskInstanceKey(s string) (TaskInstanceKey, error) {
	parts := strings.SplitN(s, "/", 4)
	if len(parts) != 4 {
		return TaskInstanceKey{}, fmt.Errorf("invalid key: %q", s)
	}
	n, err := strconv.Atoi(parts[3])
	if err != nil {
		return TaskInstanceKey{}, err
	}
	return TaskInstanceKey{DagID: parts[0], RunID: parts[1], TaskID: parts[2], TryNumber: n}, nil
}

type TaskInstance struct {
	TaskInstanceKey
	State            state.TaskState
	Operator         dag.OperatorType
	Pool             string
	Priority         int
	MaxRetries       int
	RetryDelay       time.Duration
	RetryBackoff     bool
	RetryBackoffMax  time.Duration
	ExecutionTimeout time.Duration
	TriggerRule      dag.TriggerRule
	DependsOnPast    bool
	LogicalDate      time.Time
	QueuedAt         *time.Time
	StartedAt        *time.Time
	EndedAt          *time.Time
	NextRetryAt      *time.Time
	WorkerID         string
	Reason           string
	Duration         int64 // milliseconds
}

func (ti *TaskInstance) Key() TaskInstanceKey {
	return ti.TaskInstanceKey
}

type DeadLetterEntry struct {
	Key       TaskInstanceKey
	Reason    string
	CreatedAt time.Time
}
