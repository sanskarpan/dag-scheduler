package scheduler

import (
	"context"
	"fmt"
	"time"

	"dag-scheduler/internal/events"
	"dag-scheduler/internal/queue"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"
)

type ReaperConfig struct {
	Interval                  time.Duration
	WorkerHeartbeatTimeout    time.Duration
	QueuedTaskTimeout         time.Duration
	RescheduleStuckTimeout    time.Duration // default 2h; sensors stuck in UpForReschedule
}

func DefaultReaperConfig() ReaperConfig {
	return ReaperConfig{
		Interval:               5 * time.Second,
		WorkerHeartbeatTimeout: 30 * time.Second,
		QueuedTaskTimeout:      5 * time.Minute,
		RescheduleStuckTimeout: 2 * time.Hour,
	}
}

// WorkerTracker is satisfied by *executor.WorkerRegistry without importing that package.
type WorkerTracker interface {
	DetectDeadWorkers(timeout time.Duration) []string
}

type Reaper struct {
	queue   *queue.TaskQueue
	store   store.MetadataStore
	pools   *PoolManager
	bus     *events.Bus
	cfg     ReaperConfig
	workers WorkerTracker // optional; nil = no remote workers
}

func NewReaper(q *queue.TaskQueue, st store.MetadataStore, pools *PoolManager, bus *events.Bus, cfg ReaperConfig) *Reaper {
	return &Reaper{queue: q, store: st, pools: pools, bus: bus, cfg: cfg}
}

func (r *Reaper) SetWorkerTracker(wt WorkerTracker) {
	r.workers = wt
}

func (r *Reaper) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			r.reap(ctx)
		}
	}
}

func (r *Reaper) reap(ctx context.Context) {
	// Step 1: detect dead workers
	if r.workers != nil {
		r.workers.DetectDeadWorkers(r.cfg.WorkerHeartbeatTimeout)
	}

	// Step 2: expired leases
	for _, t := range r.queue.ExpiredLeases(time.Now()) {
		ti, err := r.store.GetTaskInstance(ctx, t.TIKey)
		if err != nil {
			continue
		}

		r.bus.Publish(events.Event{Type: events.EvtZombieDetected, Extra: map[string]any{
			"task":             t.TIKey.String(),
			"worker":           t.ClaimedBy,
			"lease_expired_at": t.LeaseUntil.UnixMilli(),
		}})

		r.pools.Release(ti.Pool)

		if ti.TryNumber < ti.MaxRetries {
			delay := NextRetryDelay(ti.RetryDelay, ti.TryNumber+1, ti.RetryBackoff, ti.RetryBackoffMax)
			_ = r.store.SetNextRetryAt(ctx, t.TIKey, time.Now().Add(delay))
			_ = r.store.TransitionTask(ctx, t.TIKey, state.StateUpForRetry,
				fmt.Sprintf("zombie: lease expired (worker %s)", t.ClaimedBy))
		} else {
			_ = r.store.TransitionTask(ctx, t.TIKey, state.StateFailed, "zombie: retries exhausted")
			_ = r.store.PushToDeadLetter(ctx, t.TIKey, "lease expired, retries exhausted")
			r.bus.Publish(events.Event{Type: events.EvtDeadLetterPush, Extra: map[string]any{
				"task":   t.TIKey.String(),
				"reason": "lease expired, retries exhausted",
			}})
		}
		r.bus.Publish(events.Event{Type: events.EvtLeaseExpired, Extra: map[string]any{
			"task":   t.TIKey.String(),
			"worker": t.ClaimedBy,
		}})
	}

	// Step 3: stuck in QUEUED
	stuck, _ := r.store.ListStuckQueuedTasks(ctx, r.cfg.QueuedTaskTimeout)
	for _, ti := range stuck {
		r.bus.Publish(events.Event{Type: events.EvtTaskTimeout, Extra: map[string]any{
			"task":   ti.Key().String(),
			"reason": "stuck in queued",
		}})
		r.pools.Release(ti.Pool)
		if ti.TryNumber < ti.MaxRetries {
			delay := NextRetryDelay(ti.RetryDelay, ti.TryNumber+1, ti.RetryBackoff, ti.RetryBackoffMax)
			_ = r.store.SetNextRetryAt(ctx, ti.Key(), time.Now().Add(delay))
			_ = r.store.TransitionTask(ctx, ti.Key(), state.StateUpForRetry, "stuck in queued")
		} else {
			_ = r.store.TransitionTask(ctx, ti.Key(), state.StateFailed, "stuck in queued: retries exhausted")
			_ = r.store.PushToDeadLetter(ctx, ti.Key(), "stuck in queued, retries exhausted")
			r.bus.Publish(events.Event{Type: events.EvtDeadLetterPush, Extra: map[string]any{
				"task":   ti.Key().String(),
				"reason": "stuck in queued, retries exhausted",
			}})
		}
	}

	// Step 4: execution timeout exceeded
	timedOut, _ := r.store.ListTimedOutRunningTasks(ctx)
	for _, ti := range timedOut {
		r.bus.Publish(events.Event{Type: events.EvtTaskTimeout, Extra: map[string]any{
			"task":    ti.Key().String(),
			"timeout": ti.ExecutionTimeout.String(),
		}})
		r.pools.Release(ti.Pool)
		if ti.TryNumber < ti.MaxRetries {
			delay := NextRetryDelay(ti.RetryDelay, ti.TryNumber+1, ti.RetryBackoff, ti.RetryBackoffMax)
			_ = r.store.SetNextRetryAt(ctx, ti.Key(), time.Now().Add(delay))
			_ = r.store.TransitionTask(ctx, ti.Key(), state.StateUpForRetry, "execution timeout")
		} else {
			_ = r.store.TransitionTask(ctx, ti.Key(), state.StateFailed, "execution timeout: retries exhausted")
			_ = r.store.PushToDeadLetter(ctx, ti.Key(), "execution timeout, retries exhausted")
			r.bus.Publish(events.Event{Type: events.EvtDeadLetterPush, Extra: map[string]any{
				"task":   ti.Key().String(),
				"reason": "execution timeout, retries exhausted",
			}})
		}
	}

	// Step 5: sensors stuck in StateUpForReschedule for too long → mark failed.
	rescheduleTimeout := r.cfg.RescheduleStuckTimeout
	if rescheduleTimeout <= 0 {
		rescheduleTimeout = 2 * time.Hour
	}
	stuckReschedule, _ := r.store.ListStuckRescheduleTasks(ctx, rescheduleTimeout)
	for _, ti := range stuckReschedule {
		r.bus.Publish(events.Event{Type: events.EvtTaskTimeout, Extra: map[string]any{
			"task":    ti.Key().String(),
			"reason":  "sensor stuck in up_for_reschedule",
			"timeout": rescheduleTimeout.String(),
		}})
		r.pools.Release(ti.Pool)
		_ = r.store.TransitionTask(ctx, ti.Key(), state.StateFailed, fmt.Sprintf("sensor stuck in up_for_reschedule for >%s", rescheduleTimeout))
		_ = r.store.PushToDeadLetter(ctx, ti.Key(), "sensor reschedule timeout exceeded")
		r.bus.Publish(events.Event{Type: events.EvtDeadLetterPush, Extra: map[string]any{
			"task":   ti.Key().String(),
			"reason": "sensor reschedule timeout exceeded",
		}})
	}
}
