package queue

import (
	"container/heap"
	"errors"
	"sync"
	"time"

	"dag-scheduler/internal/events"
	"dag-scheduler/internal/store"
)

var (
	ErrNotInFlight   = errors.New("task not in flight")
	ErrNotLeaseOwner = errors.New("worker does not own this lease")
)

type QueuedTask struct {
	TIKey      store.TaskInstanceKey
	Priority   int
	EnqueuedAt time.Time
	ClaimedBy  string
	ClaimedAt  time.Time
	LeaseUntil time.Time
}

type TaskQueue struct {
	mu       sync.Mutex
	pending  *priorityHeap
	inFlight map[store.TaskInstanceKey]*QueuedTask
	bus      *events.Bus
}

func NewTaskQueue(bus *events.Bus) *TaskQueue {
	h := &priorityHeap{}
	heap.Init(h)
	return &TaskQueue{
		pending:  h,
		inFlight: make(map[store.TaskInstanceKey]*QueuedTask),
		bus:      bus,
	}
}

func (q *TaskQueue) Push(t *QueuedTask) {
	q.mu.Lock()
	defer q.mu.Unlock()
	heap.Push(q.pending, t)
}

func (q *TaskQueue) Claim(workerID string, leaseDuration time.Duration) (*QueuedTask, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.pending.Len() == 0 {
		return nil, false
	}
	t := heap.Pop(q.pending).(*QueuedTask)
	now := time.Now()
	t.ClaimedBy = workerID
	t.ClaimedAt = now
	t.LeaseUntil = now.Add(leaseDuration)
	q.inFlight[t.TIKey] = t

	if q.bus != nil {
		q.bus.Publish(events.Event{Type: events.EvtTaskClaimed, Extra: map[string]any{
			"task":        t.TIKey.String(),
			"worker":      workerID,
			"lease_until": t.LeaseUntil.UnixMilli(),
		}})
	}
	return t, true
}

func (q *TaskQueue) ExtendLease(key store.TaskInstanceKey, workerID string, d time.Duration) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	t, ok := q.inFlight[key]
	if !ok {
		return ErrNotInFlight
	}
	if t.ClaimedBy != workerID {
		return ErrNotLeaseOwner
	}
	t.LeaseUntil = time.Now().Add(d)
	return nil
}

func (q *TaskQueue) Ack(key store.TaskInstanceKey, workerID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	t, ok := q.inFlight[key]
	if !ok {
		return ErrNotInFlight
	}
	if t.ClaimedBy != workerID {
		return ErrNotLeaseOwner
	}
	delete(q.inFlight, key)
	return nil
}

func (q *TaskQueue) Nack(key store.TaskInstanceKey, workerID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	t, ok := q.inFlight[key]
	if !ok {
		return ErrNotInFlight
	}
	if t.ClaimedBy != workerID {
		return ErrNotLeaseOwner
	}
	delete(q.inFlight, key)
	t.ClaimedBy = ""
	t.ClaimedAt = time.Time{}
	t.LeaseUntil = time.Time{}
	heap.Push(q.pending, t)
	return nil
}

func (q *TaskQueue) ExpiredLeases(now time.Time) []*QueuedTask {
	q.mu.Lock()
	defer q.mu.Unlock()
	var expired []*QueuedTask
	for key, t := range q.inFlight {
		if now.After(t.LeaseUntil) {
			expired = append(expired, t)
			delete(q.inFlight, key)
		}
	}
	return expired
}

func (q *TaskQueue) Depth() (pending, inFlight int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.pending.Len(), len(q.inFlight)
}
