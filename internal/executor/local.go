package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/operator"
	"dag-scheduler/internal/queue"
	"dag-scheduler/internal/scheduler"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"
	"dag-scheduler/internal/template"
	"dag-scheduler/internal/xcom"
)

// LocalConfig holds configuration for the LocalExecutor.
type LocalConfig struct {
	NumWorkers        int
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	PollInterval      time.Duration
}

// DefaultLocalConfig returns sensible defaults.
func DefaultLocalConfig() LocalConfig {
	return LocalConfig{
		NumWorkers:        8,
		LeaseDuration:     60 * time.Second,
		HeartbeatInterval: 10 * time.Second,
		PollInterval:      200 * time.Millisecond,
	}
}

// LocalExecutor runs tasks in goroutines within the current process.
type LocalExecutor struct {
	queue    *queue.TaskQueue
	store    store.MetadataStore
	registry *dag.Registry
	ops      *operator.Registry
	xcomSt   xcom.XComStoreReader
	pools    *scheduler.PoolManager
	bus      *events.Bus
	cfg      LocalConfig

	mu          sync.Mutex
	activeTasks int
}

// NewLocal creates a LocalExecutor.
func NewLocal(
	q *queue.TaskQueue,
	st store.MetadataStore,
	reg *dag.Registry,
	ops *operator.Registry,
	xcomSt xcom.XComStoreReader,
	pools *scheduler.PoolManager,
	bus *events.Bus,
	cfg LocalConfig,
) *LocalExecutor {
	return &LocalExecutor{
		queue:    q,
		store:    st,
		registry: reg,
		ops:      ops,
		xcomSt:   xcomSt,
		pools:    pools,
		bus:      bus,
		cfg:      cfg,
	}
}

// Run starts NumWorkers goroutines and blocks until ctx is cancelled.
func (e *LocalExecutor) Run(ctx context.Context) error {
	g, ctx := errgroup.WithContext(ctx)
	for i := 0; i < e.cfg.NumWorkers; i++ {
		workerID := fmt.Sprintf("local-worker-%d", i)
		g.Go(func() error {
			return e.workerLoop(ctx, workerID)
		})
	}
	return g.Wait()
}

// Stats returns a snapshot of current executor metrics.
func (e *LocalExecutor) Stats() Stats {
	e.mu.Lock()
	defer e.mu.Unlock()
	return Stats{
		ActiveWorkers: e.cfg.NumWorkers,
		TotalCapacity: e.cfg.NumWorkers,
		ActiveTasks:   e.activeTasks,
	}
}

func (e *LocalExecutor) workerLoop(ctx context.Context, workerID string) error {
	poll := time.NewTicker(e.cfg.PollInterval)
	defer poll.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-poll.C:
			t, ok := e.queue.Claim(workerID, e.cfg.LeaseDuration)
			if !ok {
				continue
			}
			e.execute(ctx, workerID, t)
		}
	}
}

func (e *LocalExecutor) execute(ctx context.Context, workerID string, qt *queue.QueuedTask) {
	e.mu.Lock()
	e.activeTasks++
	e.mu.Unlock()

	defer func() {
		e.mu.Lock()
		e.activeTasks--
		e.mu.Unlock()
	}()

	tiKey := qt.TIKey
	ti, err := e.store.GetTaskInstance(ctx, tiKey)
	if err != nil {
		return
	}

	// Transition to RUNNING.
	if err := e.store.TransitionTask(ctx, tiKey, state.StateRunning,
		fmt.Sprintf("claimed by %s", workerID)); err != nil {
		_ = e.queue.Nack(tiKey, workerID)
		return
	}

	e.bus.Publish(events.Event{Type: events.EvtTaskStarted, Extra: map[string]any{
		"dag_id":  ti.DagID,
		"run_id":  ti.RunID,
		"task_id": ti.TaskID,
		"worker":  workerID,
	}})

	// Set up log writer.
	logWriter := &logCapturer{
		store:  e.store,
		ctx:    ctx,
		tiKey:  tiKey,
		bus:    e.bus,
		prefix: fmt.Sprintf("[%s]", ti.TaskID),
	}

	// Start heartbeat goroutine.
	hbCtx, hbCancel := context.WithCancel(ctx)
	go func() {
		tick := time.NewTicker(e.cfg.HeartbeatInterval)
		defer tick.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-tick.C:
				_ = e.queue.ExtendLease(tiKey, workerID, e.cfg.LeaseDuration)
			}
		}
	}()

	// Build execution context with optional timeout.
	execCtx := ctx
	var cancel context.CancelFunc
	if ti.ExecutionTimeout > 0 {
		execCtx, cancel = context.WithTimeout(ctx, ti.ExecutionTimeout)
		defer cancel()
	}

	// Build template context and render config.
	tc := template.TaskInstanceTemplateContext(ti, e.xcomSt)
	renderedConfig, err := template.RenderConfig(execCtx, ti2Config(ti, e.registry), tc)
	if err != nil {
		hbCancel()
		e.handleFailure(ctx, ti, err, workerID, qt)
		return
	}

	// Get operator.
	op, err := e.ops.Get(ti.Operator)
	if err != nil {
		hbCancel()
		e.handleFailure(ctx, ti, err, workerID, qt)
		return
	}

	// Execute.
	result, execErr := op.Execute(execCtx, operator.ExecRequest{
		TIKey:     tiKey,
		Config:    renderedConfig,
		XCom:      e.xcomSt,
		Logger:    logWriter,
		Templates: tc,
	})

	hbCancel()

	if execErr != nil {
		e.handleFailure(ctx, ti, execErr, workerID, qt)
		return
	}

	// Handle reschedule (sensor mode).
	if result.Reschedule != nil {
		_ = e.queue.Ack(tiKey, workerID)
		_ = e.store.SetNextRetryAt(ctx, tiKey, time.Now().Add(*result.Reschedule))
		_ = e.store.TransitionTask(ctx, tiKey, state.StateUpForReschedule, "sensor reschedule")
		e.pools.Release(ti.Pool) // Bug 23: must release pool slot or it leaks on each reschedule cycle.
		e.bus.Publish(events.Event{Type: events.EvtSensorReschedule, Extra: map[string]any{
			"task":     tiKey.String(),
			"interval": result.Reschedule.String(),
		}})
		return
	}

	// Handle branch operator: skip non-taken branches.
	if result.BranchTake != "" {
		e.handleBranch(ctx, ti, result.BranchTake)
	}

	// Push XCom values.
	if len(result.XComPush) > 0 {
		for k, v := range result.XComPush {
			b, _ := json.Marshal(v)
			_ = e.xcomSt.Push(ctx, xcom.XComEntry{
				DagID:  ti.DagID,
				RunID:  ti.RunID,
				TaskID: ti.TaskID,
				Key:    k,
				Value:  b,
			})
		}
	}

	_ = e.queue.Ack(tiKey, workerID)
	_ = e.store.TransitionTask(ctx, tiKey, state.StateSuccess, "execution completed")
	e.pools.Release(ti.Pool)

	e.bus.Publish(events.Event{Type: events.EvtTaskSuccess, Extra: map[string]any{
		"dag_id":  ti.DagID,
		"run_id":  ti.RunID,
		"task_id": ti.TaskID,
	}})
}

func (e *LocalExecutor) handleFailure(ctx context.Context, ti *store.TaskInstance, execErr error, workerID string, qt *queue.QueuedTask) {
	_ = e.queue.Ack(qt.TIKey, workerID)
	e.pools.Release(ti.Pool)

	if ti.TryNumber < ti.MaxRetries {
		delay := scheduler.NextRetryDelay(ti.RetryDelay, ti.TryNumber+1, ti.RetryBackoff, ti.RetryBackoffMax)
		_ = e.store.SetNextRetryAt(ctx, qt.TIKey, time.Now().Add(delay))
		_ = e.store.TransitionTask(ctx, qt.TIKey, state.StateUpForRetry, execErr.Error())
		e.bus.Publish(events.Event{Type: events.EvtTaskRetry, Extra: map[string]any{
			"task":    qt.TIKey.String(),
			"attempt": ti.TryNumber + 1,
			"error":   execErr.Error(),
		}})
	} else {
		_ = e.store.TransitionTask(ctx, qt.TIKey, state.StateFailed, execErr.Error())
		_ = e.store.PushToDeadLetter(ctx, qt.TIKey, execErr.Error())
		e.bus.Publish(events.Event{Type: events.EvtTaskFailed, Extra: map[string]any{
			"dag_id":  ti.DagID,
			"run_id":  ti.RunID,
			"task_id": ti.TaskID,
			"error":   execErr.Error(),
		}})
	}
}

func (e *LocalExecutor) handleBranch(ctx context.Context, ti *store.TaskInstance, takenBranch string) {
	d, ok := e.registry.Get(ti.DagID)
	if !ok {
		return
	}
	// Skip all immediate downstream tasks except the taken branch (and their descendants).
	for _, downID := range d.Downstream(ti.TaskID) {
		if downID == takenBranch {
			continue
		}
		e.skipReachable(ctx, ti.DagID, ti.RunID, d, downID)
	}
}

func (e *LocalExecutor) skipReachable(ctx context.Context, dagID, runID string, d *dag.DAG, taskID string) {
	key := store.TaskInstanceKey{DagID: dagID, RunID: runID, TaskID: taskID}
	ti, err := e.store.GetTaskInstance(ctx, key)
	if err != nil || ti.State != state.StateNone {
		return
	}
	_ = e.store.TransitionTask(ctx, key, state.StateSkipped, "branch not taken")
	e.bus.Publish(events.Event{Type: events.EvtTaskSkipped, Extra: map[string]any{
		"dag_id":  dagID,
		"run_id":  runID,
		"task_id": taskID,
	}})
	for _, down := range d.Downstream(taskID) {
		e.skipReachable(ctx, dagID, runID, d, down)
	}
}

// ti2Config extracts the static config map from the DAG definition for this task instance.
func ti2Config(ti *store.TaskInstance, reg *dag.Registry) map[string]any {
	d, ok := reg.Get(ti.DagID)
	if !ok {
		return nil
	}
	task := d.Task(ti.TaskID)
	if task == nil {
		return nil
	}
	if task.Config == nil {
		return map[string]any{}
	}
	return task.Config
}

// logCapturer buffers writes and emits each newline-terminated line to the store and event bus.
type logCapturer struct {
	store  store.MetadataStore
	ctx    context.Context
	tiKey  store.TaskInstanceKey
	bus    *events.Bus
	prefix string
	buf    bytes.Buffer
}

func (l *logCapturer) Write(p []byte) (n int, err error) {
	l.buf.Write(p)
	for {
		idx := bytes.IndexByte(l.buf.Bytes(), '\n')
		if idx < 0 {
			break
		}
		line := string(l.buf.Bytes()[:idx])
		l.buf.Next(idx + 1)
		_ = l.store.AppendLog(l.ctx, l.tiKey, line)
		l.bus.Publish(events.Event{Type: events.EvtTaskLog, Extra: map[string]any{
			"task": l.tiKey.String(),
			"line": line,
		}})
	}
	return len(p), nil
}

// Ensure logCapturer satisfies io.Writer at compile time.
var _ io.Writer = (*logCapturer)(nil)
