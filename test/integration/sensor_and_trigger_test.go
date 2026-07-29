package integration

import (
	"os"
	"testing"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
)

// TestE2E_SensorReschedule verifies that a sensor task using mode=reschedule
// correctly cycles through StateUpForReschedule → StateScheduled → ... until
// the condition is met, then reaches StateSuccess.
//
// The sensor is configured with type=file and a short poke_interval. The test
// creates the target file after a brief delay, ensuring the sensor goes through
// at least one reschedule cycle before it finds the file.
func TestE2E_SensorReschedule(t *testing.T) {
	h := NewHarness(t,
		WithWorkers(4),
		WithPollInterval(50*time.Millisecond),
		WithSchedInterval(50*time.Millisecond),
	)
	h.Start(t)

	// Create a temp file path that does NOT exist yet.
	tmpFile, err := os.CreateTemp("", "sensor-test-*.txt")
	if err != nil {
		t.Fatalf("os.CreateTemp: %v", err)
	}
	// Close it immediately so we can remove it.
	tmpFile.Close()
	if err := os.Remove(tmpFile.Name()); err != nil {
		t.Fatalf("os.Remove: %v", err)
	}

	targetPath := tmpFile.Name()

	// Re-create the file after 300ms, giving the sensor time to poke once,
	// return UpForReschedule, then succeed on the next poll.
	time.AfterFunc(300*time.Millisecond, func() {
		f, err := os.Create(targetPath)
		if err != nil {
			return
		}
		f.Close()
	})
	t.Cleanup(func() { os.Remove(targetPath) })

	d := &dag.DAG{
		DagID:  "sensor-reschedule-dag",
		Paused: false,
		Tasks: []dag.TaskDef{
			{
				TaskID:   "sensor_task",
				Operator: dag.OpSensor,
				Config: map[string]any{
					"type":          "file",
					"path":          targetPath,
					"mode":          "reschedule",
					"poke_interval": "100ms",
				},
			},
		},
	}
	h.RegisterDAG(t, d)

	run := h.TriggerRun(t, "sensor-reschedule-dag")

	const timeout = 15 * time.Second

	// The sensor must eventually reach StateSuccess once the file appears.
	// We use waitForTaskStateByID because reschedule internally reuses the
	// same task key (no TryNumber bump for reschedule — it stays at try 0).
	h.WaitForTaskState(t, "sensor-reschedule-dag", run.RunID, "sensor_task", state.StateSuccess, timeout)

	// The overall DAG run must be marked RunSuccess.
	h.WaitForRunState(t, "sensor-reschedule-dag", run.RunID, state.RunSuccess, timeout)
}

// TestE2E_TriggerRuleAllDone verifies that a task with trigger_rule=all_done
// runs even when an upstream task fails, and that the run is correctly
// marked RunFailed (because the failing task B is a leaf alongside C).
//
// DAG: A(noop) → B(shell: exit 1, no retries) → C(noop, trigger_rule=all_done)
//
// Expected outcomes:
//   - A: StateSuccess
//   - B: StateFailed
//   - C: StateSuccess   (all_done fires because B is done, even though it failed)
//   - Run: RunFailed    (B is StateFailed, so the run fails)
func TestE2E_TriggerRuleAllDone(t *testing.T) {
	h := NewHarness(t,
		WithWorkers(4),
		WithPollInterval(20*time.Millisecond),
		WithSchedInterval(20*time.Millisecond),
	)
	h.Start(t)

	d := &dag.DAG{
		DagID:  "all-done-dag",
		Paused: false,
		Tasks: []dag.TaskDef{
			{TaskID: "A", Operator: dag.OpNoop},
			{
				TaskID:      "B",
				Operator:    dag.OpShell,
				Config:      map[string]any{"command": "exit 1"},
				DependsOn:   []string{"A"},
				TriggerRule: dag.TriggerAllSuccess,
				// No retries — goes straight to StateFailed.
			},
			{
				TaskID:      "C",
				Operator:    dag.OpNoop,
				DependsOn:   []string{"B"},
				TriggerRule: dag.TriggerAllDone, // must run even after B fails
			},
		},
	}
	h.RegisterDAG(t, d)

	run := h.TriggerRun(t, "all-done-dag")

	const timeout = 10 * time.Second

	// A must succeed.
	h.WaitForTaskState(t, "all-done-dag", run.RunID, "A", state.StateSuccess, timeout)

	// B must fail (shell exit 1, no retries).
	h.WaitForTaskState(t, "all-done-dag", run.RunID, "B", state.StateFailed, timeout)

	// C must succeed despite B failing, because trigger_rule=all_done.
	h.WaitForTaskState(t, "all-done-dag", run.RunID, "C", state.StateSuccess, timeout)

	// The run itself must be RunFailed because B is StateFailed.
	h.WaitForRunState(t, "all-done-dag", run.RunID, state.RunFailed, timeout)
}
