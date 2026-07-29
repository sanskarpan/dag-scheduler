package executor

import (
	"sync"
	"time"

	"dag-scheduler/internal/events"
)

type WorkerState string

const (
	WorkerOnline   WorkerState = "online"
	WorkerBusy     WorkerState = "busy"
	WorkerDraining WorkerState = "draining"
	WorkerOffline  WorkerState = "offline"
)

type WorkerRegistration struct {
	WorkerID      string      `json:"worker_id"`
	Hostname      string      `json:"hostname"`
	Capacity      int         `json:"capacity"`
	Tags          []string    `json:"tags"`
	RegisteredAt  time.Time   `json:"registered_at"`
	LastHeartbeat time.Time   `json:"last_heartbeat"`
	ActiveTasks   int         `json:"active_tasks"`
	State         WorkerState `json:"state"`
}

type WorkerRegistry struct {
	mu      sync.RWMutex
	workers map[string]*WorkerRegistration
	bus     *events.Bus
}

func NewWorkerRegistry(bus *events.Bus) *WorkerRegistry {
	return &WorkerRegistry{
		workers: make(map[string]*WorkerRegistration),
		bus:     bus,
	}
}

func (wr *WorkerRegistry) Register(reg WorkerRegistration) {
	wr.mu.Lock()
	defer wr.mu.Unlock()
	reg.RegisteredAt = time.Now()
	reg.LastHeartbeat = time.Now()
	reg.State = WorkerOnline
	wr.workers[reg.WorkerID] = &reg
	if wr.bus != nil {
		wr.bus.Publish(events.Event{Type: events.EvtWorkerRegistered, Extra: map[string]any{
			"worker_id": reg.WorkerID,
			"capacity":  reg.Capacity,
		}})
	}
}

func (wr *WorkerRegistry) Heartbeat(id string, activeTasks int) bool {
	wr.mu.Lock()
	defer wr.mu.Unlock()
	w, ok := wr.workers[id]
	if !ok {
		return false
	}
	w.LastHeartbeat = time.Now()
	w.ActiveTasks = activeTasks

	// Never override a draining state — drain is sticky until Deregister.
	if w.State != WorkerDraining {
		if w.State == WorkerOffline {
			w.State = WorkerOnline
		}
		if activeTasks >= w.Capacity {
			w.State = WorkerBusy
		} else if w.State == WorkerBusy {
			w.State = WorkerOnline
		}
	}
	if wr.bus != nil {
		wr.bus.Publish(events.Event{Type: events.EvtWorkerHeartbeat, Extra: map[string]any{
			"worker_id":    id,
			"active_tasks": activeTasks,
		}})
	}
	return true
}

func (wr *WorkerRegistry) Drain(id string) {
	wr.mu.Lock()
	defer wr.mu.Unlock()
	if w, ok := wr.workers[id]; ok {
		w.State = WorkerDraining
		if wr.bus != nil {
			wr.bus.Publish(events.Event{Type: events.EvtWorkerDraining, Extra: map[string]any{"worker_id": id}})
		}
	}
}

func (wr *WorkerRegistry) Deregister(id string) {
	wr.mu.Lock()
	defer wr.mu.Unlock()
	delete(wr.workers, id)
}

func (wr *WorkerRegistry) List() []*WorkerRegistration {
	wr.mu.RLock()
	defer wr.mu.RUnlock()
	out := make([]*WorkerRegistration, 0, len(wr.workers))
	for _, w := range wr.workers {
		cp := *w
		out = append(out, &cp)
	}
	return out
}

func (wr *WorkerRegistry) Get(id string) (*WorkerRegistration, bool) {
	wr.mu.RLock()
	defer wr.mu.RUnlock()
	w, ok := wr.workers[id]
	if !ok {
		return nil, false
	}
	cp := *w
	return &cp, true
}

func (wr *WorkerRegistry) DetectDeadWorkers(timeout time.Duration) []string {
	wr.mu.Lock()
	defer wr.mu.Unlock()
	var dead []string
	cutoff := time.Now().Add(-timeout)
	for id, w := range wr.workers {
		if w.State != WorkerOffline && w.LastHeartbeat.Before(cutoff) {
			w.State = WorkerOffline
			dead = append(dead, id)
			if wr.bus != nil {
				wr.bus.Publish(events.Event{Type: events.EvtWorkerOffline, Extra: map[string]any{
					"worker_id":      id,
					"last_heartbeat": w.LastHeartbeat,
				}})
			}
		}
	}
	return dead
}

func (wr *WorkerRegistry) IsDraining(id string) bool {
	wr.mu.RLock()
	defer wr.mu.RUnlock()
	w, ok := wr.workers[id]
	return ok && w.State == WorkerDraining
}
