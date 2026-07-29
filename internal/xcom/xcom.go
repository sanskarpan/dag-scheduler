package xcom

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"dag-scheduler/internal/events"
)

const MaxXComValueBytes = 48 * 1024

var ErrValueTooLarge = errors.New("xcom value exceeds 48KB limit")

type XComEntry struct {
	DagID     string    `json:"dag_id"`
	RunID     string    `json:"run_id"`
	TaskID    string    `json:"task_id"`
	Key       string    `json:"key"`
	Value     []byte    `json:"value"`
	Timestamp time.Time `json:"timestamp"`
}

type XComStore interface {
	Push(ctx context.Context, e XComEntry) error
	Pull(ctx context.Context, dagID, runID, taskID, key string) ([]byte, error)
	PullAll(ctx context.Context, dagID, runID, taskID string) (map[string][]byte, error)
	Clear(ctx context.Context, dagID, runID string) error
}

type XComReader interface {
	Pull(ctx context.Context, dagID, runID, taskID, key string) ([]byte, error)
}

type MemoryXCom struct {
	mu      sync.RWMutex
	entries map[string]*XComEntry // key: dagID+"/"+runID+"/"+taskID+"/"+key
	bus     *events.Bus
}

func NewMemoryXCom(bus *events.Bus) *MemoryXCom {
	return &MemoryXCom{
		entries: make(map[string]*XComEntry),
		bus:     bus,
	}
}

func xcomKey(dagID, runID, taskID, key string) string {
	return dagID + "/" + runID + "/" + taskID + "/" + key
}

func (x *MemoryXCom) Push(_ context.Context, e XComEntry) error {
	if len(e.Value) > MaxXComValueBytes {
		return fmt.Errorf("%w: got %d bytes", ErrValueTooLarge, len(e.Value))
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	e.Timestamp = time.Now()
	cp := e
	x.entries[xcomKey(e.DagID, e.RunID, e.TaskID, e.Key)] = &cp
	if x.bus != nil {
		x.bus.Publish(events.Event{Type: events.EvtXComPush, Extra: map[string]any{
			"dag_id":  e.DagID,
			"run_id":  e.RunID,
			"task_id": e.TaskID,
			"key":     e.Key,
		}})
	}
	return nil
}

func (x *MemoryXCom) Pull(_ context.Context, dagID, runID, taskID, key string) ([]byte, error) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	e, ok := x.entries[xcomKey(dagID, runID, taskID, key)]
	if !ok {
		return nil, fmt.Errorf("xcom not found: %s/%s/%s/%s", dagID, runID, taskID, key)
	}
	return e.Value, nil
}

func (x *MemoryXCom) PullAll(_ context.Context, dagID, runID, taskID string) (map[string][]byte, error) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	prefix := dagID + "/" + runID + "/" + taskID + "/"
	result := make(map[string][]byte)
	for k, e := range x.entries {
		if len(k) > len(prefix) && k[:len(prefix)] == prefix {
			key := k[len(prefix):]
			result[key] = e.Value
		}
	}
	return result, nil
}

func (x *MemoryXCom) Clear(_ context.Context, dagID, runID string) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	prefix := dagID + "/" + runID + "/"
	for k := range x.entries {
		if len(k) >= len(prefix) && k[:len(prefix)] == prefix {
			delete(x.entries, k)
		}
	}
	return nil
}

// XComStoreReader combines push and pull capabilities.
type XComStoreReader interface {
	XComStore
	XComReader
}

// PushJSON is a helper that JSON-encodes the value before pushing.
func (x *MemoryXCom) PushJSON(ctx context.Context, dagID, runID, taskID, key string, val any) error {
	b, err := json.Marshal(val)
	if err != nil {
		return err
	}
	return x.Push(ctx, XComEntry{
		DagID:  dagID,
		RunID:  runID,
		TaskID: taskID,
		Key:    key,
		Value:  b,
	})
}
