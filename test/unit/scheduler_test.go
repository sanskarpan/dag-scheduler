package unit

import (
	"context"
	"testing"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/queue"
	"dag-scheduler/internal/scheduler"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScheduler_LinearDag(t *testing.T) {
	yamlSrc := `
dag_id: linear
start_date: "2026-01-01T00:00:00Z"
tasks:
  - {task_id: a}
  - {task_id: b, depends_on: [a]}
  - {task_id: c, depends_on: [b]}
`
	d, err := dag.ParseYAML([]byte(yamlSrc))
	require.NoError(t, err)

	reg := dag.NewRegistry()
	reg.Register(d)

	bus := events.NewBus()
	st := store.NewMemoryStore()
	q := queue.NewTaskQueue(bus)
	pools := scheduler.NewPoolManager(map[string]int{"default": 16}, bus)
	cfg := scheduler.DefaultConfig()
	sched := scheduler.New(reg, st, q, pools, bus, cfg)

	ctx := context.Background()
	run, err := sched.TriggerRun(ctx, "linear", nil)
	require.NoError(t, err)

	// Run one tick — should schedule root task 'a'
	err = sched.Tick(ctx)
	require.NoError(t, err)

	tis, _ := st.ListTaskInstances(ctx, "linear", run.RunID)
	stateMap := map[string]state.TaskState{}
	for _, ti := range tis {
		stateMap[ti.TaskID] = ti.State
	}
	assert.Equal(t, state.StateQueued, stateMap["a"])
	assert.Equal(t, state.StateNone, stateMap["b"])
	assert.Equal(t, state.StateNone, stateMap["c"])
}

func TestPool_ExhaustionBlocks(t *testing.T) {
	bus := events.NewBus()
	pm := scheduler.NewPoolManager(map[string]int{"test_pool": 3}, bus)
	pm.Lock()
	defer pm.Unlock()
	assert.True(t, pm.TryAcquire("test_pool"))
	assert.True(t, pm.TryAcquire("test_pool"))
	assert.True(t, pm.TryAcquire("test_pool"))
	assert.False(t, pm.TryAcquire("test_pool"), "4th acquire on pool of 3 should fail")
}
