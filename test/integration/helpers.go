// Package integration provides helpers for wiring up a full in-process
// scheduler + executor stack in integration tests.
package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/executor"
	"dag-scheduler/internal/operator"
	"dag-scheduler/internal/queue"
	"dag-scheduler/internal/scheduler"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"
	"dag-scheduler/internal/xcom"
)

// Harness holds all components of a running scheduler+executor stack.
type Harness struct {
	Bus      *events.Bus
	Store    *store.MemoryStore
	Queue    *queue.TaskQueue
	XCom     *xcom.MemoryXCom
	Registry *dag.Registry
	Ops      *operator.Registry
	Pools    *scheduler.PoolManager
	Sched    *scheduler.Scheduler
	Exec     *executor.LocalExecutor
}

// HarnessOption lets callers customise the Harness before it starts.
type HarnessOption func(*harnessConfig)

type harnessConfig struct {
	numWorkers  int
	pollInterval time.Duration
	schedInterval time.Duration
	poolSlots   map[string]int
}

// WithWorkers overrides the number of executor goroutines (default 4).
func WithWorkers(n int) HarnessOption {
	return func(c *harnessConfig) { c.numWorkers = n }
}

// WithPollInterval overrides the executor poll interval (default 50 ms).
func WithPollInterval(d time.Duration) HarnessOption {
	return func(c *harnessConfig) { c.pollInterval = d }
}

// WithSchedInterval overrides the scheduler tick interval (default 50 ms).
func WithSchedInterval(d time.Duration) HarnessOption {
	return func(c *harnessConfig) { c.schedInterval = d }
}

// WithPool adds a named pool with the given slot count.
func WithPool(name string, slots int) HarnessOption {
	return func(c *harnessConfig) {
		if c.poolSlots == nil {
			c.poolSlots = make(map[string]int)
		}
		c.poolSlots[name] = slots
	}
}

// NewHarness constructs the full stack. Call h.Start to begin scheduling.
func NewHarness(t *testing.T, opts ...HarnessOption) *Harness {
	t.Helper()
	cfg := &harnessConfig{
		numWorkers:   4,
		pollInterval:  50 * time.Millisecond,
		schedInterval: 50 * time.Millisecond,
	}
	for _, o := range opts {
		o(cfg)
	}

	bus := events.NewBus()
	st := store.NewMemoryStore()
	q := queue.NewTaskQueue(bus)
	xcomSt := xcom.NewMemoryXCom(bus)
	reg := dag.NewRegistry()
	ops := operator.DefaultRegistry()
	pools := scheduler.NewPoolManager(cfg.poolSlots, bus)

	schedCfg := scheduler.DefaultConfig()
	schedCfg.Interval = cfg.schedInterval

	sched := scheduler.New(reg, st, q, pools, bus, schedCfg)

	execCfg := executor.DefaultLocalConfig()
	execCfg.NumWorkers = cfg.numWorkers
	execCfg.PollInterval = cfg.pollInterval
	execCfg.LeaseDuration = 30 * time.Second
	execCfg.HeartbeatInterval = 5 * time.Second

	exec := executor.NewLocal(q, st, reg, ops, xcomSt, pools, bus, execCfg)

	return &Harness{
		Bus:      bus,
		Store:    st,
		Queue:    q,
		XCom:     xcomSt,
		Registry: reg,
		Ops:      ops,
		Pools:    pools,
		Sched:    sched,
		Exec:     exec,
	}
}

// Start launches the scheduler and executor in background goroutines.
// It returns a cancel function; call it (or let the test's t.Cleanup run it)
// to stop everything.
func (h *Harness) Start(t *testing.T) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())

	go func() { _ = h.Sched.Run(ctx) }()
	go func() { _ = h.Exec.Run(ctx) }()

	t.Cleanup(cancel)
	return cancel
}

// RegisterDAG adds a DAG definition to the registry after calling BuildGraph.
func (h *Harness) RegisterDAG(t *testing.T, d *dag.DAG) {
	t.Helper()
	if err := d.BuildGraph(); err != nil {
		t.Fatalf("RegisterDAG: BuildGraph failed: %v", err)
	}
	h.Registry.Register(d)
}

// TriggerRun manually creates a dag run and returns it.
func (h *Harness) TriggerRun(t *testing.T, dagID string) *store.DagRun {
	t.Helper()
	run, err := h.Sched.TriggerRun(context.Background(), dagID, nil)
	if err != nil {
		t.Fatalf("TriggerRun(%q): %v", dagID, err)
	}
	return run
}

// WaitForRunState polls until the dag run reaches the expected state or the
// deadline is exceeded. It fails the test on timeout.
func (h *Harness) WaitForRunState(t *testing.T, dagID, runID string, want state.RunState, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		run, err := h.Store.GetDagRun(context.Background(), dagID, runID)
		if err == nil && run.State == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	run, _ := h.Store.GetDagRun(context.Background(), dagID, runID)
	got := state.RunState("unknown")
	if run != nil {
		got = run.State
	}
	t.Fatalf("WaitForRunState(%q, %q): timed out after %s; want %s got %s", dagID, runID, timeout, want, got)
}

// WaitForTaskState polls until the given task instance reaches the expected
// state or the deadline is exceeded.
func (h *Harness) WaitForTaskState(t *testing.T, dagID, runID, taskID string, want state.TaskState, timeout time.Duration) {
	t.Helper()
	key := store.TaskInstanceKey{DagID: dagID, RunID: runID, TaskID: taskID}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ti, err := h.Store.GetTaskInstance(context.Background(), key)
		if err == nil && ti.State == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	ti, _ := h.Store.GetTaskInstance(context.Background(), key)
	got := state.TaskState("unknown")
	if ti != nil {
		got = ti.State
	}
	t.Fatalf("WaitForTaskState(%q, %q, %q): timed out after %s; want %s got %s", dagID, runID, taskID, timeout, want, got)
}

// CollectEvents subscribes to the bus and returns a channel that receives
// events matching any of the given types. The subscription is removed when ctx
// is cancelled or the test ends.
func (h *Harness) CollectEvents(t *testing.T, ctx context.Context, types ...events.EventType) <-chan events.Event {
	t.Helper()
	clientID := fmt.Sprintf("test-collector-%d", time.Now().UnixNano())
	raw := h.Bus.Subscribe(clientID)
	out := make(chan events.Event, 256)

	typeSet := make(map[events.EventType]bool, len(types))
	for _, et := range types {
		typeSet[et] = true
	}

	go func() {
		defer h.Bus.Unsubscribe(clientID)
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-raw:
				if !ok {
					return
				}
				if len(typeSet) == 0 || typeSet[ev.Type] {
					select {
					case out <- ev:
					default:
					}
				}
			}
		}
	}()

	return out
}

// SimpleDAG builds a linear A → B → C dag using the noop operator.
func SimpleDAG(dagID string) *dag.DAG {
	return &dag.DAG{
		DagID:   dagID,
		Paused:  false,
		Tasks: []dag.TaskDef{
			{TaskID: "A", Operator: dag.OpNoop},
			{TaskID: "B", Operator: dag.OpNoop, DependsOn: []string{"A"}},
			{TaskID: "C", Operator: dag.OpNoop, DependsOn: []string{"B"}},
		},
	}
}
