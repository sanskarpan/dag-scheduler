package integration

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/xcom"
)

// TestE2E_BranchSkipPropagation verifies that the branch operator correctly
// skips the non-taken downstream path.
//
// DAG structure:
//
//	branch_task → path_a (noop)
//	           ↘ path_b (noop)
//
// branch_task is a branch operator whose condition evaluates to true,
// so it always takes "path_a". path_b should be skipped.
func TestE2E_BranchSkipPropagation(t *testing.T) {
	h := NewHarness(t,
		WithWorkers(4),
		WithPollInterval(20*time.Millisecond),
		WithSchedInterval(20*time.Millisecond),
	)
	h.Start(t)

	// condition "1" evaluates to truthy (non-empty, non-"false", non-"0")
	// so branch takes if_true="path_a", leaving path_b un-taken.
	d := &dag.DAG{
		DagID:  "branch-skip-dag",
		Paused: false,
		Tasks: []dag.TaskDef{
			{
				TaskID:   "branch_task",
				Operator: dag.OpBranch,
				Config: map[string]any{
					"condition": "1",
					"if_true":   "path_a",
					"if_false":  "path_b",
				},
			},
			{
				TaskID:      "path_a",
				Operator:    dag.OpNoop,
				DependsOn:   []string{"branch_task"},
				TriggerRule: dag.TriggerAllSuccess,
			},
			{
				TaskID:      "path_b",
				Operator:    dag.OpNoop,
				DependsOn:   []string{"branch_task"},
				TriggerRule: dag.TriggerAllSuccess,
			},
		},
	}
	h.RegisterDAG(t, d)

	run := h.TriggerRun(t, "branch-skip-dag")

	const timeout = 10 * time.Second

	// branch_task itself should succeed.
	h.WaitForTaskState(t, "branch-skip-dag", run.RunID, "branch_task", state.StateSuccess, timeout)

	// path_a is the taken branch — it should be scheduled and succeed.
	h.WaitForTaskState(t, "branch-skip-dag", run.RunID, "path_a", state.StateSuccess, timeout)

	// path_b is NOT taken — executor.skipReachable marks it StateSkipped.
	h.WaitForTaskState(t, "branch-skip-dag", run.RunID, "path_b", state.StateSkipped, timeout)
}

// TestE2E_RetriesExhausted verifies that:
//  1. A task configured with retries=1 that always fails exhausts its retry budget.
//  2. After exhaustion, the task reaches StateFailed.
//  3. The dead letter queue has an entry for this task.
//  4. The DAG run is marked RunFailed.
func TestE2E_RetriesExhausted(t *testing.T) {
	h := NewHarness(t,
		WithWorkers(4),
		WithPollInterval(20*time.Millisecond),
		WithSchedInterval(20*time.Millisecond),
	)
	h.Start(t)

	retries := 1
	retryDelay := 50 * time.Millisecond // tiny so test completes quickly

	d := &dag.DAG{
		DagID:  "retries-exhausted-dag",
		Paused: false,
		Tasks: []dag.TaskDef{
			{
				TaskID:     "always_fail",
				Operator:   dag.OpShell,
				Config:     map[string]any{"command": "exit 1"},
				Retries:    &retries,
				RetryDelay: &retryDelay,
			},
		},
	}
	h.RegisterDAG(t, d)

	run := h.TriggerRun(t, "retries-exhausted-dag")

	const timeout = 15 * time.Second

	// Task must eventually reach StateFailed (after exhausting 1 retry).
	// waitForTaskStateByID is used because retries bump TryNumber in the store key.
	waitForTaskStateByID(t, h, "retries-exhausted-dag", run.RunID, "always_fail", state.StateFailed, timeout)

	// DAG run must be marked as RunFailed.
	h.WaitForRunState(t, "retries-exhausted-dag", run.RunID, state.RunFailed, timeout)

	// Dead letter queue must contain an entry for this task.
	deadline := time.Now().Add(timeout)
	var found bool
	for time.Now().Before(deadline) {
		entries, err := h.Store.ListDeadLetter(context.Background())
		if err == nil {
			for _, e := range entries {
				if e.Key.DagID == "retries-exhausted-dag" &&
					e.Key.RunID == run.RunID &&
					e.Key.TaskID == "always_fail" {
					found = true
					break
				}
			}
		}
		if found {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !found {
		t.Error("expected dead letter queue entry for always_fail task, but none found")
	}
}

// TestE2E_PoolContention verifies that a named pool with 2 slots correctly
// limits concurrent task execution when 6 tasks all compete for those slots.
//
// The test uses event counting to verify the concurrency cap is never exceeded,
// and verifies all 6 tasks complete successfully (no deadlock).
func TestE2E_PoolContention(t *testing.T) {
	const poolName = "tight"
	const poolSlots = 2
	const numTasks = 6

	h := NewHarness(t,
		WithWorkers(8),
		WithPollInterval(20*time.Millisecond),
		WithSchedInterval(20*time.Millisecond),
		WithPool(poolName, poolSlots),
	)
	h.Start(t)

	taskIDs := []string{"P1", "P2", "P3", "P4", "P5", "P6"}
	tasks := make([]dag.TaskDef, numTasks)
	for i, id := range taskIDs {
		tasks[i] = dag.TaskDef{
			TaskID:   id,
			Operator: dag.OpNoop,
			Pool:     poolName,
		}
	}

	d := &dag.DAG{
		DagID:  "pool-contention-dag",
		Paused: false,
		Tasks:  tasks,
	}
	h.RegisterDAG(t, d)

	// Track peak concurrency via events.
	evCtx, evCancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(evCancel)

	startedCh := h.CollectEvents(t, evCtx, events.EvtTaskStarted, events.EvtTaskSuccess, events.EvtTaskFailed)

	run := h.TriggerRun(t, "pool-contention-dag")

	// Monitor peak concurrent running tasks via events.
	var inFlight int64
	var peakConcurrent int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ev := range startedCh {
			rid, _ := ev.Extra["run_id"].(string)
			if rid != run.RunID {
				continue
			}
			switch ev.Type {
			case events.EvtTaskStarted:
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
			case events.EvtTaskSuccess, events.EvtTaskFailed:
				atomic.AddInt64(&inFlight, -1)
			}
		}
	}()

	const timeout = 20 * time.Second

	// All 6 tasks must complete successfully.
	for _, id := range taskIDs {
		h.WaitForTaskState(t, "pool-contention-dag", run.RunID, id, state.StateSuccess, timeout)
	}
	h.WaitForRunState(t, "pool-contention-dag", run.RunID, state.RunSuccess, timeout)

	evCancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
	}

	peak := atomic.LoadInt64(&peakConcurrent)
	t.Logf("pool contention: peak concurrent tasks=%d pool_slots=%d", peak, poolSlots)

	if peak > poolSlots {
		t.Errorf("peak concurrent tasks %d exceeded pool slots %d — pool contention not enforced", peak, poolSlots)
	}

	// Pool must have no leaked slots after run.
	stats := h.Pools.Stats()
	if s, ok := stats[poolName]; ok {
		if s.Used != 0 {
			t.Errorf("pool %q still shows %d used slots after run (expected 0)", poolName, s.Used)
		}
	}
}

// TestE2E_XComPassthrough verifies the XCom store works correctly:
//   - A value pushed into the store is retrievable by key.
//   - JSON encoding/decoding round-trips correctly.
//   - The XCom store is accessible via h.XCom from the harness.
//
// This is a focused in-process test (no DAG run) that validates the XCom
// store independently before integrating with a full DAG execution.
func TestE2E_XComPassthrough(t *testing.T) {
	h := NewHarness(t)
	// No need to Start — we're testing the XCom store directly.

	ctx := context.Background()

	const dagID = "xcom-dag"
	const runID = "run-001"
	const taskID = "task_a"
	const key = "result"

	type Payload struct {
		Count int    `json:"count"`
		Label string `json:"label"`
	}

	payload := Payload{Count: 42, Label: "hello"}
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}

	// Push a value.
	if err := h.XCom.Push(ctx, xcom.XComEntry{
		DagID:  dagID,
		RunID:  runID,
		TaskID: taskID,
		Key:    key,
		Value:  payloadBytes,
	}); err != nil {
		t.Fatalf("XCom.Push: %v", err)
	}

	// Pull it back and verify round-trip.
	got, err := h.XCom.Pull(ctx, dagID, runID, taskID, key)
	if err != nil {
		t.Fatalf("XCom.Pull: %v", err)
	}

	var decoded Payload
	if err := json.Unmarshal(got, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}

	if decoded.Count != payload.Count || decoded.Label != payload.Label {
		t.Errorf("XCom round-trip: got %+v, want %+v", decoded, payload)
	}

	// PullAll should return all keys for this task.
	all, err := h.XCom.PullAll(ctx, dagID, runID, taskID)
	if err != nil {
		t.Fatalf("XCom.PullAll: %v", err)
	}
	if _, ok := all[key]; !ok {
		t.Errorf("XCom.PullAll: key %q not found in result %v", key, all)
	}

	// Verify a missing key returns an error.
	_, err = h.XCom.Pull(ctx, dagID, runID, taskID, "nonexistent_key")
	if err == nil {
		t.Error("XCom.Pull for missing key: expected error, got nil")
	}
}

// TestE2E_DagRunFinalizationSuccess runs a simple linear A→B→C DAG and verifies:
//  1. The run state reaches RunSuccess (not just individual task states).
//  2. All leaf tasks are in a terminal state after run completion.
//  3. No task instances are left in a non-terminal state.
func TestE2E_DagRunFinalizationSuccess(t *testing.T) {
	h := NewHarness(t,
		WithWorkers(4),
		WithPollInterval(20*time.Millisecond),
		WithSchedInterval(20*time.Millisecond),
	)
	h.Start(t)

	d := &dag.DAG{
		DagID:  "finalization-dag",
		Paused: false,
		Tasks: []dag.TaskDef{
			{TaskID: "A", Operator: dag.OpNoop},
			{TaskID: "B", Operator: dag.OpNoop, DependsOn: []string{"A"}, TriggerRule: dag.TriggerAllSuccess},
			{TaskID: "C", Operator: dag.OpNoop, DependsOn: []string{"B"}, TriggerRule: dag.TriggerAllSuccess},
		},
	}
	h.RegisterDAG(t, d)

	run := h.TriggerRun(t, "finalization-dag")

	const timeout = 10 * time.Second

	// Wait for overall run success — the key assertion.
	h.WaitForRunState(t, "finalization-dag", run.RunID, state.RunSuccess, timeout)

	// Cross-check: all individual tasks are in terminal state.
	tis, err := h.Store.ListTaskInstances(context.Background(), "finalization-dag", run.RunID)
	if err != nil {
		t.Fatalf("ListTaskInstances: %v", err)
	}

	if len(tis) != 3 {
		t.Fatalf("expected 3 task instances, got %d", len(tis))
	}

	for _, ti := range tis {
		if !ti.State.IsTerminal() {
			t.Errorf("task %s is in non-terminal state %s after RunSuccess", ti.TaskID, ti.State)
		}
	}

	// Leaf task C must be in StateSuccess.
	// (leaf = no downstream tasks)
	h.WaitForTaskState(t, "finalization-dag", run.RunID, "C", state.StateSuccess, timeout)
}
