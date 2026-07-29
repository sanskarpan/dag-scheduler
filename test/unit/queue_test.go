package unit

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"dag-scheduler/internal/queue"
	"dag-scheduler/internal/store"

	"github.com/stretchr/testify/assert"
)

func TestQueue_PriorityOrder(t *testing.T) {
	q := queue.NewTaskQueue(nil)
	q.Push(&queue.QueuedTask{TIKey: store.TaskInstanceKey{TaskID: "t1"}, Priority: 1, EnqueuedAt: time.Now()})
	q.Push(&queue.QueuedTask{TIKey: store.TaskInstanceKey{TaskID: "t5"}, Priority: 5, EnqueuedAt: time.Now()})
	q.Push(&queue.QueuedTask{TIKey: store.TaskInstanceKey{TaskID: "t3"}, Priority: 3, EnqueuedAt: time.Now()})

	t1, ok := q.Claim("w", time.Minute)
	assert.True(t, ok)
	assert.Equal(t, 5, t1.Priority)

	t2, ok := q.Claim("w", time.Minute)
	assert.True(t, ok)
	assert.Equal(t, 3, t2.Priority)

	t3, ok := q.Claim("w", time.Minute)
	assert.True(t, ok)
	assert.Equal(t, 1, t3.Priority)
}

func TestQueue_LeaseExclusivity(t *testing.T) {
	q := queue.NewTaskQueue(nil)
	for i := 0; i < 100; i++ {
		q.Push(&queue.QueuedTask{
			TIKey:      store.TaskInstanceKey{TaskID: fmt.Sprintf("t%d", i)},
			EnqueuedAt: time.Now(),
		})
	}

	var mu sync.Mutex
	claimed := make(map[string]string)
	var wg sync.WaitGroup

	for w := 0; w < 10; w++ {
		wg.Add(1)
		go func(workerID string) {
			defer wg.Done()
			for {
				task, ok := q.Claim(workerID, time.Minute)
				if !ok {
					return
				}
				mu.Lock()
				if prev, dup := claimed[task.TIKey.TaskID]; dup {
					t.Errorf("task %s claimed by both %s and %s", task.TIKey.TaskID, prev, workerID)
				}
				claimed[task.TIKey.TaskID] = workerID
				mu.Unlock()
			}
		}(fmt.Sprintf("w%d", w))
	}
	wg.Wait()
	assert.Len(t, claimed, 100)
}

func TestQueue_AckByNonOwner(t *testing.T) {
	q := queue.NewTaskQueue(nil)
	q.Push(&queue.QueuedTask{TIKey: store.TaskInstanceKey{TaskID: "t1"}, EnqueuedAt: time.Now()})
	task, _ := q.Claim("worker-a", time.Minute)
	err := q.Ack(task.TIKey, "worker-b")
	assert.ErrorIs(t, err, queue.ErrNotLeaseOwner)
}

func TestQueue_ExpiredLeases(t *testing.T) {
	q := queue.NewTaskQueue(nil)
	q.Push(&queue.QueuedTask{TIKey: store.TaskInstanceKey{TaskID: "t1"}, EnqueuedAt: time.Now()})
	_, _ = q.Claim("w", 10*time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	expired := q.ExpiredLeases(time.Now())
	assert.Len(t, expired, 1)
	assert.Equal(t, "t1", expired[0].TIKey.TaskID)
}
