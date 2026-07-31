package scheduler

import (
	"context"
	"fmt"
	"sort"
	"sync/atomic"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/queue"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"
)

type Config struct {
	Interval       time.Duration
	Parallelism    int
	MaxTisPerQuery int
	LeaseDuration  time.Duration
}

func DefaultConfig() Config {
	return Config{
		Interval:       time.Second,
		Parallelism:    32,
		MaxTisPerQuery: 512,
		LeaseDuration:  60 * time.Second,
	}
}

type Scheduler struct {
	registry *dag.Registry
	store    store.MetadataStore
	queue    *queue.TaskQueue
	pools    *PoolManager
	bus      *events.Bus
	cfg      Config
	running  atomic.Bool
}

// Running reports whether the scheduler has completed at least one tick.
// Used by the gateway /readyz probe.
func (s *Scheduler) Running() bool { return s.running.Load() }

func New(
	registry *dag.Registry,
	st store.MetadataStore,
	q *queue.TaskQueue,
	pools *PoolManager,
	bus *events.Bus,
	cfg Config,
) *Scheduler {
	return &Scheduler{
		registry: registry,
		store:    st,
		queue:    q,
		pools:    pools,
		bus:      bus,
		cfg:      cfg,
	}
}

func (s *Scheduler) Run(ctx context.Context) error {
	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := s.tick(ctx); err != nil {
				s.bus.Publish(events.Event{Type: events.EvtSchedulerError, Extra: map[string]any{"err": err.Error()}})
			}
			s.running.Store(true)
		}
	}
}

// Tick is the public entry point for a single scheduler cycle (useful for testing).
func (s *Scheduler) Tick(ctx context.Context) error {
	return s.tick(ctx)
}

func (s *Scheduler) tick(ctx context.Context) error {
	start := time.Now()

	runsCreated := 0
	runsBefore, _ := s.store.ListActiveDagRuns(ctx)
	if err := s.createDagRuns(ctx); err != nil {
		return err
	}
	runsAfter, _ := s.store.ListActiveDagRuns(ctx)
	if len(runsAfter) > len(runsBefore) {
		runsCreated = len(runsAfter) - len(runsBefore)
	}

	runs, err := s.store.ListActiveDagRuns(ctx)
	if err != nil {
		return err
	}
	for _, run := range runs {
		if err := s.scheduleDagRun(ctx, run); err != nil {
			return err
		}
	}

	queuedBefore := s.store.CountRunningOrQueued(ctx)
	if err := s.enqueueReadyTasks(ctx); err != nil {
		return err
	}
	queuedAfter := s.store.CountRunningOrQueued(ctx)
	tasksEnqueued := 0
	if queuedAfter > queuedBefore {
		tasksEnqueued = queuedAfter - queuedBefore
	}

	retriesReadyBefore, _ := s.store.ListTasksReadyForRetry(ctx, time.Now())
	if err := s.processRetries(ctx); err != nil {
		return err
	}
	retriesProcessed := len(retriesReadyBefore)

	if err := s.finalizeDagRuns(ctx, runs); err != nil {
		return err
	}

	s.bus.Publish(events.Event{Type: events.EvtSchedulerTick, Extra: map[string]any{
		"duration_ms":       time.Since(start).Milliseconds(),
		"active_runs":       len(runs),
		"runs_created":      runsCreated,
		"tasks_enqueued":    tasksEnqueued,
		"retries_processed": retriesProcessed,
		"total_dags":        len(s.registry.All()),
		"running_tasks":     s.store.CountRunningOrQueued(ctx),
	}})
	return nil
}

func (s *Scheduler) createDagRuns(ctx context.Context) error {
	for _, d := range s.registry.All() {
		if s.registry.IsPaused(d.DagID) || d.Schedule == "" {
			continue
		}

		activeCount, _ := s.store.CountActiveDagRuns(ctx, d.DagID)
		maxActive := d.MaxActiveRuns
		if maxActive <= 0 {
			maxActive = 1
		}
		if activeCount >= maxActive {
			continue
		}

		lastRun, _ := s.store.LatestDagRun(ctx, d.DagID)
		var nextLogical time.Time
		if lastRun == nil {
			nextLogical = d.StartDate
		} else {
			nextLogical = d.NextSchedule(lastRun.LogicalDate)
		}

		now := time.Now().UTC()

		// If no catchup, jump directly to the most recent missed interval
		// so we create only ONE run (the latest) instead of replaying all missed runs.
		if !d.Catchup && !nextLogical.IsZero() && nextLogical.Before(now) {
			most := d.MostRecentSchedule(now)
			if !most.IsZero() && most.After(nextLogical) {
				nextLogical = most
			}
		}

		for !nextLogical.IsZero() && nextLogical.Before(now) && activeCount < maxActive {
			intervalEnd := d.NextSchedule(nextLogical)
			if intervalEnd.IsZero() || intervalEnd.After(now) {
				break
			}

			run := &store.DagRun{
				RunID:       fmt.Sprintf("scheduled__%s", nextLogical.Format(time.RFC3339)),
				DagID:       d.DagID,
				LogicalDate: nextLogical,
				State:       state.RunRunning,
				RunType:     store.RunTypeScheduled,
				StartedAt:   now,
			}
			if err := s.store.CreateDagRun(ctx, run); err != nil {
				return err
			}
			if err := s.store.CreateTaskInstances(ctx, run, d); err != nil {
				return err
			}

			s.bus.Publish(events.Event{Type: events.EvtDagRunCreated, Extra: map[string]any{
				"dag_id":       d.DagID,
				"run_id":       run.RunID,
				"logical_date": nextLogical,
			}})

			activeCount++
			if !d.Catchup {
				break
			}
			nextLogical = intervalEnd
		}
	}
	return nil
}

func (s *Scheduler) scheduleDagRun(ctx context.Context, run *store.DagRun) error {
	d, ok := s.registry.Get(run.DagID)
	if !ok {
		return fmt.Errorf("dag %s not in registry", run.DagID)
	}

	tis, err := s.store.ListTaskInstances(ctx, run.DagID, run.RunID)
	if err != nil {
		return err
	}

	byID := make(map[string]*store.TaskInstance, len(tis))
	stateByTask := make(map[string]state.TaskState, len(tis))
	for _, ti := range tis {
		byID[ti.TaskID] = ti
		stateByTask[ti.TaskID] = ti.State
	}

	for _, taskID := range d.TopoOrder() {
		ti := byID[taskID]
		if ti == nil || ti.State != state.StateNone {
			continue
		}

		task := d.Task(taskID)
		upstreamIDs := d.Upstream(taskID)

		if len(upstreamIDs) == 0 {
			if err := s.transition(ctx, ti, state.StateScheduled, "root task"); err != nil {
				return err
			}
			stateByTask[taskID] = state.StateScheduled
			continue
		}

		counts := TallyUpstream(upstreamIDs, stateByTask)
		decision := EvaluateTriggerRule(task.TriggerRule, counts)

		s.bus.Publish(events.Event{Type: events.EvtTriggerEvaluated, Extra: map[string]any{
			"dag_id":   run.DagID,
			"run_id":   run.RunID,
			"task_id":  taskID,
			"rule":     string(task.TriggerRule),
			"counts":   counts,
			"decision": decision.String(),
		}})

		if decision == DecisionRun && task.DependsOnPast {
			ok, err := s.store.PreviousRunTaskSucceeded(ctx, run.DagID, taskID, run.LogicalDate)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		}

		switch decision {
		case DecisionRun:
			if err := s.transition(ctx, ti, state.StateScheduled,
				fmt.Sprintf("trigger_rule %s satisfied", task.TriggerRule)); err != nil {
				return err
			}
			stateByTask[taskID] = state.StateScheduled
		case DecisionSkip:
			if err := s.transition(ctx, ti, state.StateSkipped, "upstream skipped or rule unsatisfiable"); err != nil {
				return err
			}
			stateByTask[taskID] = state.StateSkipped
		case DecisionUpstreamFailed:
			if err := s.transition(ctx, ti, state.StateUpstreamFailed, "upstream failure"); err != nil {
				return err
			}
			stateByTask[taskID] = state.StateUpstreamFailed
		}
	}
	return nil
}

func (s *Scheduler) enqueueReadyTasks(ctx context.Context) error {
	s.pools.Lock()
	defer s.pools.Unlock()

	globalSlots := s.cfg.Parallelism - s.store.CountRunningOrQueued(ctx)
	if globalSlots <= 0 {
		return nil
	}

	candidates, err := s.store.ListScheduledTaskInstances(ctx, s.cfg.MaxTisPerQuery)
	if err != nil {
		return err
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].Priority != candidates[j].Priority {
			return candidates[i].Priority > candidates[j].Priority
		}
		return candidates[i].LogicalDate.Before(candidates[j].LogicalDate)
	})

	dagActive := make(map[string]int)
	enqueued := 0

	for _, ti := range candidates {
		if enqueued >= globalSlots {
			break
		}
		d, ok := s.registry.Get(ti.DagID)
		if !ok {
			continue
		}
		if s.registry.IsPaused(d.DagID) {
			continue
		}

		if _, seen := dagActive[ti.DagID]; !seen {
			n, _ := s.store.CountRunningTasksInDag(ctx, ti.DagID)
			dagActive[ti.DagID] = n
		}
		maxActive := d.MaxActiveTasks
		if maxActive <= 0 {
			maxActive = 16
		}
		if dagActive[ti.DagID] >= maxActive {
			continue
		}

		if !s.pools.TryAcquire(ti.Pool) {
			continue
		}

		if err := s.transition(ctx, ti, state.StateQueued, "slot acquired"); err != nil {
			s.pools.Release(ti.Pool)
			continue
		}
		s.queue.Push(&queue.QueuedTask{
			TIKey:      ti.Key(),
			Priority:   ti.Priority,
			EnqueuedAt: time.Now(),
		})
		dagActive[ti.DagID]++
		enqueued++
	}
	return nil
}

func (s *Scheduler) processRetries(ctx context.Context) error {
	retryable, err := s.store.ListTasksReadyForRetry(ctx, time.Now())
	if err != nil {
		return err
	}
	for _, ti := range retryable {
		if err := s.transition(ctx, ti, state.StateScheduled,
			fmt.Sprintf("retry attempt %d/%d", ti.TryNumber+1, ti.MaxRetries)); err != nil {
			continue
		}
		s.bus.Publish(events.Event{Type: events.EvtTaskRetry, Extra: map[string]any{
			"task":    ti.Key().String(),
			"attempt": ti.TryNumber + 1,
		}})
	}
	return nil
}

func (s *Scheduler) finalizeDagRuns(ctx context.Context, runs []*store.DagRun) error {
	for _, run := range runs {
		if _, ok := s.registry.Get(run.DagID); !ok {
			continue
		}

		tis, err := s.store.ListTaskInstances(ctx, run.DagID, run.RunID)
		if err != nil {
			return err
		}

		allTerminal := true
		for _, ti := range tis {
			if !ti.State.IsTerminal() {
				allTerminal = false
				break
			}
		}
		if !allTerminal {
			continue
		}

		runFailed := false
		for _, ti := range tis {
			if ti.State == state.StateFailed || ti.State == state.StateUpstreamFailed {
				runFailed = true
				break
			}
		}

		newState := state.RunSuccess
		evtType := events.EvtDagRunSuccess
		if runFailed {
			newState = state.RunFailed
			evtType = events.EvtDagRunFailed
		}

		if err := s.store.UpdateDagRunState(ctx, run.DagID, run.RunID, newState); err != nil {
			return err
		}
		s.bus.Publish(events.Event{Type: evtType, Extra: map[string]any{
			"dag_id": run.DagID,
			"run_id": run.RunID,
		}})
	}
	return nil
}

func (s *Scheduler) transition(ctx context.Context, ti *store.TaskInstance, to state.TaskState, reason string) error {
	if err := s.store.TransitionTask(ctx, ti.Key(), to, reason); err != nil {
		return err
	}
	evtMap := map[state.TaskState]events.EventType{
		state.StateScheduled:      events.EvtTaskScheduled,
		state.StateQueued:         events.EvtTaskQueued,
		state.StateSkipped:        events.EvtTaskSkipped,
		state.StateUpstreamFailed: events.EvtTaskUpstreamFailed,
	}
	if evt, ok := evtMap[to]; ok {
		s.bus.Publish(events.Event{Type: evt, Extra: map[string]any{
			"dag_id":  ti.DagID,
			"run_id":  ti.RunID,
			"task_id": ti.TaskID,
			"reason":  reason,
		}})
	}
	return nil
}

// TriggerRun manually triggers a DAG run.
func (s *Scheduler) TriggerRun(ctx context.Context, dagID string, conf map[string]any) (*store.DagRun, error) {
	d, ok := s.registry.Get(dagID)
	if !ok {
		return nil, fmt.Errorf("dag %s not found", dagID)
	}
	now := time.Now().UTC()
	run := &store.DagRun{
		RunID:       fmt.Sprintf("manual__%s", now.Format(time.RFC3339)),
		DagID:       dagID,
		LogicalDate: now,
		State:       state.RunRunning,
		RunType:     store.RunTypeManual,
		StartedAt:   now,
		Conf:        conf,
	}
	if err := s.store.CreateDagRun(ctx, run); err != nil {
		return nil, err
	}
	if err := s.store.CreateTaskInstances(ctx, run, d); err != nil {
		return nil, err
	}
	s.bus.Publish(events.Event{Type: events.EvtDagRunCreated, Extra: map[string]any{
		"dag_id":   dagID,
		"run_id":   run.RunID,
		"run_type": "manual",
	}})
	return run, nil
}
