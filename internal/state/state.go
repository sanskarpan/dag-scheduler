package state

type TaskState string

const (
	StateNone            TaskState = "none"
	StateScheduled       TaskState = "scheduled"
	StateQueued          TaskState = "queued"
	StateRunning         TaskState = "running"
	StateSuccess         TaskState = "success"
	StateFailed          TaskState = "failed"
	StateUpstreamFailed  TaskState = "upstream_failed"
	StateSkipped         TaskState = "skipped"
	StateUpForRetry      TaskState = "up_for_retry"
	StateUpForReschedule TaskState = "up_for_reschedule"
	StateDeferred        TaskState = "deferred"
)

func (s TaskState) IsTerminal() bool {
	switch s {
	case StateSuccess, StateFailed, StateUpstreamFailed, StateSkipped:
		return true
	}
	return false
}

func (s TaskState) IsDone() bool { return s.IsTerminal() }

func (s TaskState) IsRunnable() bool {
	return s == StateScheduled || s == StateUpForRetry
}

func (s TaskState) Color() string {
	switch s {
	case StateNone:
		return "#475569"
	case StateScheduled:
		return "#0ea5e9"
	case StateQueued:
		return "#6366f1"
	case StateRunning:
		return "#10b981"
	case StateSuccess:
		return "#22c55e"
	case StateFailed:
		return "#ef4444"
	case StateUpstreamFailed:
		return "#f97316"
	case StateSkipped:
		return "#ec4899"
	case StateUpForRetry:
		return "#f59e0b"
	case StateUpForReschedule:
		return "#14b8a6"
	case StateDeferred:
		return "#8b5cf6"
	}
	return "#475569"
}

type RunState string

const (
	RunQueued  RunState = "queued"
	RunRunning RunState = "running"
	RunSuccess RunState = "success"
	RunFailed  RunState = "failed"
)

var validTransitions = map[TaskState][]TaskState{
	StateNone:            {StateScheduled, StateSkipped, StateUpstreamFailed},
	StateScheduled:       {StateQueued, StateSkipped, StateUpstreamFailed},
	StateQueued:          {StateRunning, StateUpForRetry, StateFailed},
	StateRunning:         {StateSuccess, StateFailed, StateUpForRetry, StateUpForReschedule, StateDeferred},
	StateUpForRetry:      {StateScheduled, StateFailed},
	StateUpForReschedule: {StateScheduled, StateFailed},
	StateDeferred:        {StateScheduled, StateFailed},
	StateSuccess:         {},
	StateFailed:          {},
	StateUpstreamFailed:  {},
	StateSkipped:         {},
}

func CanTransition(from, to TaskState) bool {
	for _, allowed := range validTransitions[from] {
		if allowed == to {
			return true
		}
	}
	return false
}
