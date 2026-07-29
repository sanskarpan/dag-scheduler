package unit

import (
	"testing"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/scheduler"

	"github.com/stretchr/testify/assert"
)

func TestTrigger_TableDriven(t *testing.T) {
	c := func(total, success, failed, upstreamFailed, skipped, done int) scheduler.UpstreamCounts {
		return scheduler.UpstreamCounts{
			Total:          total,
			Success:        success,
			Failed:         failed,
			UpstreamFailed: upstreamFailed,
			Skipped:        skipped,
			Done:           done,
		}
	}

	cases := []struct {
		name string
		rule dag.TriggerRule
		c    scheduler.UpstreamCounts
		want scheduler.TriggerDecision
	}{
		// all_success
		{"all_success/all ok", dag.TriggerAllSuccess, c(3, 3, 0, 0, 0, 3), scheduler.DecisionRun},
		{"all_success/one failed", dag.TriggerAllSuccess, c(3, 2, 1, 0, 0, 3), scheduler.DecisionUpstreamFailed},
		{"all_success/one skip", dag.TriggerAllSuccess, c(3, 2, 0, 0, 1, 3), scheduler.DecisionSkip},
		{"all_success/skip+fail", dag.TriggerAllSuccess, c(3, 1, 1, 0, 1, 3), scheduler.DecisionUpstreamFailed},
		{"all_success/partial", dag.TriggerAllSuccess, c(3, 1, 0, 0, 0, 1), scheduler.DecisionWait},

		// all_done
		{"all_done/mixed", dag.TriggerAllDone, c(3, 1, 1, 0, 1, 3), scheduler.DecisionRun},
		{"all_done/partial", dag.TriggerAllDone, c(3, 1, 0, 0, 0, 1), scheduler.DecisionWait},

		// all_failed
		{"all_failed/all failed", dag.TriggerAllFailed, c(3, 0, 3, 0, 0, 3), scheduler.DecisionRun},
		{"all_failed/one success", dag.TriggerAllFailed, c(3, 1, 2, 0, 0, 3), scheduler.DecisionSkip},
		{"all_failed/partial", dag.TriggerAllFailed, c(3, 0, 1, 0, 0, 1), scheduler.DecisionWait},

		// all_done_min_one_success
		{"admos/all done one success", dag.TriggerAllDoneMinOneSuccess, c(3, 1, 2, 0, 0, 3), scheduler.DecisionRun},
		{"admos/all done no success", dag.TriggerAllDoneMinOneSuccess, c(3, 0, 3, 0, 0, 3), scheduler.DecisionSkip},
		{"admos/partial", dag.TriggerAllDoneMinOneSuccess, c(3, 1, 0, 0, 0, 1), scheduler.DecisionWait},

		// one_success
		{"one_success/early", dag.TriggerOneSuccess, c(3, 1, 0, 0, 0, 1), scheduler.DecisionRun},
		{"one_success/none", dag.TriggerOneSuccess, c(3, 0, 3, 0, 0, 3), scheduler.DecisionSkip},
		{"one_success/wait", dag.TriggerOneSuccess, c(3, 0, 0, 0, 0, 0), scheduler.DecisionWait},

		// one_failed
		{"one_failed/one failed", dag.TriggerOneFailed, c(3, 0, 1, 0, 0, 1), scheduler.DecisionRun},
		{"one_failed/all success", dag.TriggerOneFailed, c(3, 3, 0, 0, 0, 3), scheduler.DecisionSkip},
		{"one_failed/wait", dag.TriggerOneFailed, c(3, 0, 0, 0, 0, 0), scheduler.DecisionWait},

		// one_done
		{"one_done/one success", dag.TriggerOneDone, c(3, 1, 0, 0, 0, 1), scheduler.DecisionRun},
		{"one_done/one failed", dag.TriggerOneDone, c(3, 0, 1, 0, 0, 1), scheduler.DecisionRun},
		{"one_done/wait", dag.TriggerOneDone, c(3, 0, 0, 0, 0, 0), scheduler.DecisionWait},

		// none_failed
		{"none_failed/all success", dag.TriggerNoneFailed, c(3, 3, 0, 0, 0, 3), scheduler.DecisionRun},
		{"none_failed/one failed", dag.TriggerNoneFailed, c(3, 2, 1, 0, 0, 3), scheduler.DecisionUpstreamFailed},
		{"none_failed/all skipped", dag.TriggerNoneFailed, c(3, 0, 0, 0, 3, 3), scheduler.DecisionRun},
		{"none_failed/wait", dag.TriggerNoneFailed, c(3, 1, 0, 0, 0, 1), scheduler.DecisionWait},

		// none_failed_min_one_success
		{"nfmos/all skipped", dag.TriggerNoneFailedMinOneSuccess, c(2, 0, 0, 0, 2, 2), scheduler.DecisionSkip},
		{"nfmos/one ok one skip", dag.TriggerNoneFailedMinOneSuccess, c(2, 1, 0, 0, 1, 2), scheduler.DecisionRun},
		{"nfmos/one failed", dag.TriggerNoneFailedMinOneSuccess, c(2, 1, 1, 0, 0, 2), scheduler.DecisionUpstreamFailed},
		{"nfmos/wait", dag.TriggerNoneFailedMinOneSuccess, c(2, 1, 0, 0, 0, 1), scheduler.DecisionWait},

		// none_skipped
		{"none_skipped/all success", dag.TriggerNoneSkipped, c(3, 3, 0, 0, 0, 3), scheduler.DecisionRun},
		{"none_skipped/one skipped", dag.TriggerNoneSkipped, c(3, 2, 0, 0, 1, 3), scheduler.DecisionSkip},
		{"none_skipped/wait", dag.TriggerNoneSkipped, c(3, 1, 0, 0, 0, 1), scheduler.DecisionWait},

		// always
		{"always/runs always", dag.TriggerAlways, c(0, 0, 0, 0, 0, 0), scheduler.DecisionRun},
		{"always/runs with deps", dag.TriggerAlways, c(3, 0, 3, 0, 0, 3), scheduler.DecisionRun},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := scheduler.EvaluateTriggerRule(tc.rule, tc.c)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestTrigger_AllSuccess_FailBeatsSkip(t *testing.T) {
	c := scheduler.UpstreamCounts{Total: 3, Success: 1, Failed: 1, Skipped: 1, Done: 3}
	got := scheduler.EvaluateTriggerRule(dag.TriggerAllSuccess, c)
	assert.Equal(t, scheduler.DecisionUpstreamFailed, got, "failure must beat skip in all_success")
}
