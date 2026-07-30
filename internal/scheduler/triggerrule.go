package scheduler

import (
	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
)

type UpstreamCounts struct {
	Total          int
	Success        int
	Failed         int
	UpstreamFailed int
	Skipped        int
	Done           int
}

type TriggerDecision int

const (
	DecisionWait           TriggerDecision = iota
	DecisionRun
	DecisionSkip
	DecisionUpstreamFailed
)

func (d TriggerDecision) String() string {
	switch d {
	case DecisionWait:
		return "wait"
	case DecisionRun:
		return "run"
	case DecisionSkip:
		return "skip"
	case DecisionUpstreamFailed:
		return "upstream_failed"
	}
	return "unknown"
}

func EvaluateTriggerRule(rule dag.TriggerRule, c UpstreamCounts) TriggerDecision {
	switch rule {
	case dag.TriggerAllSuccess:
		if c.Success == c.Total {
			return DecisionRun
		}
		if c.Failed > 0 || c.UpstreamFailed > 0 {
			return DecisionUpstreamFailed
		}
		if c.Skipped > 0 {
			return DecisionSkip
		}
		return DecisionWait

	case dag.TriggerAllFailed:
		if c.Failed+c.UpstreamFailed == c.Total {
			return DecisionRun
		}
		if c.Success > 0 {
			return DecisionSkip
		}
		if c.Done == c.Total {
			return DecisionSkip
		}
		return DecisionWait

	case dag.TriggerAllDone:
		if c.Done == c.Total {
			return DecisionRun
		}
		return DecisionWait

	case dag.TriggerAllDoneMinOneSuccess:
		if c.Done == c.Total {
			if c.Success >= 1 {
				return DecisionRun
			}
			return DecisionSkip
		}
		return DecisionWait

	case dag.TriggerOneSuccess:
		if c.Success >= 1 {
			return DecisionRun
		}
		if c.Done == c.Total {
			return DecisionSkip
		}
		return DecisionWait

	case dag.TriggerOneFailed:
		if c.Failed+c.UpstreamFailed >= 1 {
			return DecisionRun
		}
		if c.Done == c.Total {
			return DecisionSkip
		}
		return DecisionWait

	case dag.TriggerOneDone:
		// Bug 37: skipped and upstream_failed count as "done" — use c.Done not Success+Failed.
		if c.Done >= 1 {
			return DecisionRun
		}
		return DecisionWait

	case dag.TriggerNoneFailed:
		if c.Failed > 0 || c.UpstreamFailed > 0 {
			return DecisionUpstreamFailed
		}
		if c.Done == c.Total {
			return DecisionRun
		}
		return DecisionWait

	case dag.TriggerNoneFailedMinOneSuccess:
		if c.Failed > 0 || c.UpstreamFailed > 0 {
			return DecisionUpstreamFailed
		}
		if c.Done == c.Total {
			if c.Success >= 1 {
				return DecisionRun
			}
			return DecisionSkip
		}
		return DecisionWait

	case dag.TriggerNoneSkipped:
		if c.Skipped > 0 {
			return DecisionSkip
		}
		if c.Done == c.Total {
			return DecisionRun
		}
		return DecisionWait

	case dag.TriggerAlways:
		// Bug 36: must still wait for all upstream to reach any terminal state.
		// Without this, a task with trigger_rule=always fires before its depends_on
		// tasks have even started, violating the DAG dependency order.
		if c.Done == c.Total {
			return DecisionRun
		}
		return DecisionWait

	default:
		return DecisionWait
	}
}

func TallyUpstream(ids []string, states map[string]state.TaskState) UpstreamCounts {
	c := UpstreamCounts{Total: len(ids)}
	for _, id := range ids {
		switch states[id] {
		case state.StateSuccess:
			c.Success++
			c.Done++
		case state.StateFailed:
			c.Failed++
			c.Done++
		case state.StateUpstreamFailed:
			c.UpstreamFailed++
			c.Done++
		case state.StateSkipped:
			c.Skipped++
			c.Done++
		}
	}
	return c
}
