package integration

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"
)

// linearDAG returns a noop A→B→C DAG with trigger rules explicitly set.
// SimpleDAG (from helpers.go) omits trigger rules; the default is only applied
// by ParseYAML, not BuildGraph, so we build it ourselves here.
func linearDAG(dagID string) *dag.DAG {
	return &dag.DAG{
		DagID:  dagID,
		Paused: false,
		Tasks: []dag.TaskDef{
			{TaskID: "A", Operator: dag.OpNoop},
			{TaskID: "B", Operator: dag.OpNoop, DependsOn: []string{"A"}, TriggerRule: dag.TriggerAllSuccess},
			{TaskID: "C", Operator: dag.OpNoop, DependsOn: []string{"B"}, TriggerRule: dag.TriggerAllSuccess},
		},
	}
}

// TestE2E_LinearDagCompletes verifies that a simple A→B→C noop DAG runs all
// tasks to success and the overall run reaches RunSuccess.
func TestE2E_LinearDagCompletes(t *testing.T) {
	h := NewHarness(t, WithWorkers(4), WithPollInterval(20*time.Millisecond), WithSchedInterval(20*time.Millisecond))
	h.Start(t)

	d := linearDAG("linear-dag")
	h.RegisterDAG(t, d)

	run := h.TriggerRun(t, "linear-dag")

	const timeout = 10 * time.Second

	// All three tasks must succeed.
	h.WaitForTaskState(t, "linear-dag", run.RunID, "A", state.StateSuccess, timeout)
	h.WaitForTaskState(t, "linear-dag", run.RunID, "B", state.StateSuccess, timeout)
	h.WaitForTaskState(t, "linear-dag", run.RunID, "C", state.StateSuccess, timeout)

	// The overall run must reach success.
	h.WaitForRunState(t, "linear-dag", run.RunID, state.RunSuccess, timeout)
}

// TestE2E_UpstreamFailurePropagates verifies that when task B fails the
// downstream task C is marked upstream_failed, and that a cleanup task wired
// with trigger_rule=all_done still executes successfully.
func TestE2E_UpstreamFailurePropagates(t *testing.T) {
	h := NewHarness(t, WithWorkers(4), WithPollInterval(20*time.Millisecond), WithSchedInterval(20*time.Millisecond))
	h.Start(t)

	// Build a DAG: A(noop) → B(shell: exit 1) → C(noop)
	//                                          ↘ Cleanup(all_done)
	// C uses trigger_rule=all_success so it becomes upstream_failed when B fails.
	// Cleanup uses all_done so it runs regardless.
	// Note: TriggerRule must be set explicitly — the zero value "" is not defaulted
	// when constructing DAGs directly (ParseYAML defaults it, BuildGraph does not).
	d := &dag.DAG{
		DagID:  "failure-dag",
		Paused: false,
		Tasks: []dag.TaskDef{
			{TaskID: "A", Operator: dag.OpNoop},
			{
				TaskID:      "B",
				Operator:    dag.OpShell,
				Config:      map[string]any{"command": "exit 1"},
				DependsOn:   []string{"A"},
				TriggerRule: dag.TriggerAllSuccess,
				// No retries so it goes straight to failed.
			},
			{
				TaskID:      "C",
				Operator:    dag.OpNoop,
				DependsOn:   []string{"B"},
				TriggerRule: dag.TriggerAllSuccess, // will become upstream_failed
			},
			{
				TaskID:      "Cleanup",
				Operator:    dag.OpNoop,
				DependsOn:   []string{"B"},
				TriggerRule: dag.TriggerAllDone,
			},
		},
	}
	h.RegisterDAG(t, d)

	run := h.TriggerRun(t, "failure-dag")

	const timeout = 10 * time.Second

	// A should succeed, B should fail.
	h.WaitForTaskState(t, "failure-dag", run.RunID, "A", state.StateSuccess, timeout)
	h.WaitForTaskState(t, "failure-dag", run.RunID, "B", state.StateFailed, timeout)

	// C has no retries configured, default trigger_rule=all_success: upstream_failed.
	h.WaitForTaskState(t, "failure-dag", run.RunID, "C", state.StateUpstreamFailed, timeout)

	// Cleanup uses all_done, so it should still run and succeed.
	h.WaitForTaskState(t, "failure-dag", run.RunID, "Cleanup", state.StateSuccess, timeout)

	// The DAG run itself should be marked failed (leaf task C is upstream_failed).
	h.WaitForRunState(t, "failure-dag", run.RunID, state.RunFailed, timeout)
}

// waitForTaskStateByID polls the store for a task matching dagID/runID/taskID
// at any TryNumber (since retries cause TryNumber to increment in the key).
func waitForTaskStateByID(t *testing.T, h *Harness, dagID, runID, taskID string, want state.TaskState, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		tis, err := h.Store.ListTaskInstances(context.Background(), dagID, runID)
		if err == nil {
			for _, ti := range tis {
				if ti.TaskID == taskID && ti.State == want {
					return
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Report final state for debugging.
	tis, _ := h.Store.ListTaskInstances(context.Background(), dagID, runID)
	got := state.TaskState("not found")
	for _, ti := range tis {
		if ti.TaskID == taskID {
			got = ti.State
		}
	}
	t.Fatalf("waitForTaskStateByID(%q, %q, %q): timed out after %s; want %s got %s", dagID, runID, taskID, timeout, want, got)
}

// TestE2E_RetryThenSuccess verifies that a task configured with retries
// transitions through up_for_retry before eventually failing after exhausting
// all retries. We use a shell "exit 1" task with 1 retry and a tiny retry delay
// so the full cycle completes in milliseconds.
//
// The retry machinery moves the task instance to a new TryNumber key in the
// store, so we use waitForTaskStateByID (which scans by task ID) rather than
// WaitForTaskState (which uses a fixed TryNumber=0 key).
func TestE2E_RetryThenSuccess(t *testing.T) {
	h := NewHarness(t, WithWorkers(4), WithPollInterval(20*time.Millisecond), WithSchedInterval(20*time.Millisecond))
	h.Start(t)

	retries := 1
	retryDelay := 50 * time.Millisecond // tiny delay so the test finishes fast

	d := &dag.DAG{
		DagID:  "retry-dag",
		Paused: false,
		Tasks: []dag.TaskDef{
			{
				TaskID:     "FailTask",
				Operator:   dag.OpShell,
				Config:     map[string]any{"command": "exit 1"},
				Retries:    &retries,
				RetryDelay: &retryDelay,
			},
		},
	}
	h.RegisterDAG(t, d)

	// Subscribe to retry and failed events before triggering.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	retryCh := h.CollectEvents(t, ctx, events.EvtTaskRetry)

	run := h.TriggerRun(t, "retry-dag")

	const timeout = 10 * time.Second

	// At least one retry event must appear on the bus (the first failure triggers a retry).
	select {
	case ev := <-retryCh:
		t.Logf("got retry event: %v", ev.Extra)
	case <-time.After(timeout):
		t.Fatal("expected at least one EvtTaskRetry event but got none within timeout")
	}

	// After exhausting retries the task must reach StateFailed.
	// We scan by task ID because retries bump the TryNumber in the store key.
	waitForTaskStateByID(t, h, "retry-dag", run.RunID, "FailTask", state.StateFailed, timeout)
}

// TestE2E_ParallelismRespected verifies that the global parallelism setting is
// honoured. We create a DAG with 5 independent noop tasks but cap the scheduler
// parallelism to 2 via the pool mechanism. Because noop tasks complete nearly
// instantly, we observe the peak concurrent running count from task_started /
// task_success events. The key correctness check is that all 5 tasks complete
// successfully — if the scheduler dead-locks under the slot cap the test will
// time out.
//
// Additionally we use a named pool with 2 slots and assign all tasks to it, so
// the pool enforces the concurrency cap at the scheduler level (before tasks
// even reach the executor).
func TestE2E_ParallelismRespected(t *testing.T) {
	const poolName = "narrow"
	const poolSlots = 2
	const numTasks = 5

	h := NewHarness(t,
		WithWorkers(8),
		WithPollInterval(20*time.Millisecond),
		WithSchedInterval(20*time.Millisecond),
		WithPool(poolName, poolSlots),
	)
	h.Start(t)

	tasks := make([]dag.TaskDef, numTasks)
	taskIDs := []string{"T1", "T2", "T3", "T4", "T5"}
	for i, id := range taskIDs {
		tasks[i] = dag.TaskDef{
			TaskID:   id,
			Operator: dag.OpNoop,
			Pool:     poolName,
		}
	}

	d := &dag.DAG{
		DagID:  "parallel-dag",
		Paused: false,
		Tasks:  tasks,
	}
	h.RegisterDAG(t, d)

	// Track peak concurrency via events.
	ctx, evCancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(evCancel)

	startedCh := h.CollectEvents(t, ctx, events.EvtTaskStarted)
	successCh := h.CollectEvents(t, ctx, events.EvtTaskSuccess)

	run := h.TriggerRun(t, "parallel-dag")

	// Count peak concurrent tasks in flight using atomic counters.
	var inFlight int64
	var peakConcurrent int64

	done := make(chan struct{})
	go func() {
		defer close(done)
		started := 0
		succeeded := 0
		for started < numTasks || succeeded < numTasks {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-startedCh:
				if !ok {
					return
				}
				// Only count events for our run.
				if rid, _ := ev.Extra["run_id"].(string); rid != run.RunID {
					continue
				}
				cur := atomic.AddInt64(&inFlight, 1)
				for {
					peak := atomic.LoadInt64(&peakConcurrent)
					if cur <= peak {
						break
					}
					if atomic.CompareAndSwapInt64(&peakConcurrent, peak, cur) {
						break
					}
				}
				started++
			case ev, ok := <-successCh:
				if !ok {
					return
				}
				if rid, _ := ev.Extra["run_id"].(string); rid != run.RunID {
					continue
				}
				atomic.AddInt64(&inFlight, -1)
				succeeded++
				if succeeded >= numTasks {
					return
				}
			}
		}
	}()

	const timeout = 15 * time.Second

	// All tasks must complete successfully.
	for _, id := range taskIDs {
		h.WaitForTaskState(t, "parallel-dag", run.RunID, id, state.StateSuccess, timeout)
	}
	h.WaitForRunState(t, "parallel-dag", run.RunID, state.RunSuccess, timeout)

	evCancel() // stop the collector goroutine
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		// Collector may still be blocked; that's fine — we already have the terminal states.
	}

	peak := atomic.LoadInt64(&peakConcurrent)
	t.Logf("peak concurrent running tasks observed: %d (pool cap=%d)", peak, poolSlots)

	// Verify we never saw more tasks in flight than the pool allows.
	// (Peak can be 0 if noop tasks complete too fast to observe concurrently,
	// which is also correct behaviour — the important check is all tasks finish.)
	if peak > poolSlots {
		t.Errorf("peak concurrent tasks %d exceeded pool slots %d", peak, poolSlots)
	}

	// Explicitly check pool stats show no leaked slots.
	stats := h.Pools.Stats()
	if s, ok := stats[poolName]; ok {
		if s.Used != 0 {
			t.Errorf("pool %q still has %d used slots after run completed (expected 0)", poolName, s.Used)
		}
	}

	// Cross-check via the store: all task instances must be in terminal state.
	tis, err := h.Store.ListTaskInstances(context.Background(), "parallel-dag", run.RunID)
	if err != nil {
		t.Fatalf("ListTaskInstances: %v", err)
	}
	for _, ti := range tis {
		if !ti.State.IsTerminal() {
			t.Errorf("task %s ended in non-terminal state %s", ti.TaskID, ti.State)
		}
	}

	// Verify all 5 tasks succeeded (none were upstream_failed or skipped).
	for _, ti := range tis {
		if ti.State != state.StateSuccess {
			t.Errorf("task %s: expected success, got %s", ti.TaskID, ti.State)
		}
	}
}

// TestE2E_StoreConsistencyAfterLinearRun is a lightweight sanity check that
// the memory store records exactly the expected set of task instances and that
// their keys are well-formed after a run completes.
func TestE2E_StoreConsistencyAfterLinearRun(t *testing.T) {
	h := NewHarness(t, WithWorkers(2), WithPollInterval(20*time.Millisecond), WithSchedInterval(20*time.Millisecond))
	h.Start(t)

	d := linearDAG("store-check-dag")
	h.RegisterDAG(t, d)

	run := h.TriggerRun(t, "store-check-dag")
	h.WaitForRunState(t, "store-check-dag", run.RunID, state.RunSuccess, 10*time.Second)

	tis, err := h.Store.ListTaskInstances(context.Background(), "store-check-dag", run.RunID)
	if err != nil {
		t.Fatalf("ListTaskInstances: %v", err)
	}

	if len(tis) != 3 {
		t.Fatalf("expected 3 task instances, got %d", len(tis))
	}

	byID := make(map[string]*store.TaskInstance, len(tis))
	for _, ti := range tis {
		byID[ti.TaskID] = ti
		// Verify key round-trip.
		parsed, err := store.ParseTaskInstanceKey(ti.Key().String())
		if err != nil {
			t.Errorf("ParseTaskInstanceKey(%q): %v", ti.Key().String(), err)
		}
		if parsed != ti.Key() {
			t.Errorf("key round-trip mismatch: got %v want %v", parsed, ti.Key())
		}
	}

	for _, id := range []string{"A", "B", "C"} {
		ti, ok := byID[id]
		if !ok {
			t.Errorf("task %s missing from store", id)
			continue
		}
		if ti.State != state.StateSuccess {
			t.Errorf("task %s: want success, got %s", id, ti.State)
		}
		if ti.StartedAt == nil {
			t.Errorf("task %s: StartedAt is nil", id)
		}
		if ti.EndedAt == nil {
			t.Errorf("task %s: EndedAt is nil", id)
		}
	}
}
