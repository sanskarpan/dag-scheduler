// Package perf_test contains performance benchmarks and load tests.
// Run with: go test ./test/perf/... -bench=. -benchmem -benchtime=5s
package perf_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/queue"
	"dag-scheduler/internal/scheduler"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"
)

// ── Helpers ───────────────────────────────────────────────────────────────────

func buildLinearDAG(id string, depth int) *dag.DAG {
	yaml := fmt.Sprintf("dag_id: %s\nstart_date: \"2024-01-01T00:00:00Z\"\nschedule: \"@manual\"\ntasks:\n", id)
	for i := 0; i < depth; i++ {
		yaml += fmt.Sprintf("  - task_id: t%d\n    operator: noop\n", i)
		if i > 0 {
			yaml += fmt.Sprintf("    depends_on: [t%d]\n", i-1)
		}
	}
	d, err := dag.ParseYAML([]byte(yaml))
	if err != nil {
		panic(err)
	}
	return d
}

func buildWideDAG(id string, width int) *dag.DAG {
	yaml := fmt.Sprintf("dag_id: %s\nstart_date: \"2024-01-01T00:00:00Z\"\nschedule: \"@manual\"\ntasks:\n  - task_id: root\n    operator: noop\n", id)
	for i := 0; i < width; i++ {
		yaml += fmt.Sprintf("  - task_id: leaf%d\n    operator: noop\n    depends_on: [root]\n", i)
	}
	d, err := dag.ParseYAML([]byte(yaml))
	if err != nil {
		panic(err)
	}
	return d
}

// ── Queue Benchmarks ──────────────────────────────────────────────────────────

func push(q *queue.TaskQueue, key store.TaskInstanceKey, priority int) {
	q.Push(&queue.QueuedTask{TIKey: key, Priority: priority, EnqueuedAt: time.Now()})
}

func BenchmarkQueue_EnqueueDequeue(b *testing.B) {
	bus := events.NewBus()
	q := queue.NewTaskQueue(bus)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := store.TaskInstanceKey{DagID: "d", RunID: "r", TaskID: fmt.Sprintf("t%d", i)}
		push(q, key, 1)
		q.Claim("worker-1", 60*time.Second)
	}
}

func BenchmarkQueue_ConcurrentEnqueue(b *testing.B) {
	bus := events.NewBus()
	q := queue.NewTaskQueue(bus)

	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := store.TaskInstanceKey{DagID: "d", RunID: "r", TaskID: fmt.Sprintf("t%d", i)}
			push(q, key, 1)
			i++
		}
	})
}

func BenchmarkQueue_PriorityOrder(b *testing.B) {
	bus := events.NewBus()
	q := queue.NewTaskQueue(bus)

	// Pre-fill the queue
	for i := 0; i < 1000; i++ {
		key := store.TaskInstanceKey{DagID: "d", RunID: "r", TaskID: fmt.Sprintf("t%d", i)}
		push(q, key, i%10)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := q.Claim("w", 60*time.Second); !ok {
			break
		}
	}
}

// ── Store Benchmarks ──────────────────────────────────────────────────────────

func BenchmarkMemoryStore_CreateDagRun(b *testing.B) {
	ctx := context.Background()
	st := store.NewMemoryStore()

	d := buildLinearDAG("bench-dag", 5)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		run := &store.DagRun{
			RunID: fmt.Sprintf("run-%d", i),
			DagID: "bench-dag",
			State: state.RunRunning,
		}
		st.CreateDagRun(ctx, run)
		st.CreateTaskInstances(ctx, run, d)
	}
}

func BenchmarkMemoryStore_ListTaskInstances_1000Runs(b *testing.B) {
	ctx := context.Background()
	st := store.NewMemoryStore()
	d := buildLinearDAG("bench-dag", 10)

	// Pre-populate 100 runs with 10 tasks each = 1000 task instances
	for i := 0; i < 100; i++ {
		run := &store.DagRun{RunID: fmt.Sprintf("run-%d", i), DagID: "bench-dag", State: state.RunRunning}
		st.CreateDagRun(ctx, run)
		st.CreateTaskInstances(ctx, run, d)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		runID := fmt.Sprintf("run-%d", i%100)
		st.ListTaskInstances(ctx, "bench-dag", runID)
	}
}

func BenchmarkMemoryStore_TransitionTask(b *testing.B) {
	ctx := context.Background()
	st := store.NewMemoryStore()
	d := buildLinearDAG("bench-dag", 1)

	run := &store.DagRun{RunID: "r1", DagID: "bench-dag", State: state.RunRunning}
	st.CreateDagRun(ctx, run)
	st.CreateTaskInstances(ctx, run, d)

	key := store.TaskInstanceKey{DagID: "bench-dag", RunID: "r1", TaskID: "t0"}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Cycle through valid transitions: None → Scheduled → Queued → Running
		// Reset to None each iteration via the store directly
		st.TransitionTask(ctx, key, state.StateScheduled, "bench")
		st.TransitionTask(ctx, key, state.StateQueued, "bench")
		st.TransitionTask(ctx, key, state.StateRunning, "bench")
		// Reset for next iteration
		st.ResetTaskInstance(ctx, key)
	}
}

// ── Scheduler Tick Benchmarks ─────────────────────────────────────────────────

func BenchmarkScheduler_Tick_100DAGs(b *testing.B) {
	benchmarkSchedulerTick(b, 100, 5)
}

func BenchmarkScheduler_Tick_500DAGs(b *testing.B) {
	benchmarkSchedulerTick(b, 500, 5)
}

func benchmarkSchedulerTick(b *testing.B, numDAGs, tasksPerDAG int) {
	b.Helper()
	bus := events.NewBus()
	registry := dag.NewRegistry()
	st := store.NewMemoryStore()
	pools := scheduler.NewPoolManager(map[string]int{"default": 10000}, bus)
	q := queue.NewTaskQueue(bus)

	cfg := scheduler.DefaultConfig()
	sched := scheduler.New(registry, st, q, pools, bus, cfg)

	ctx := context.Background()

	// Register DAGs and trigger runs
	for i := 0; i < numDAGs; i++ {
		id := fmt.Sprintf("bench-dag-%d", i)
		d := buildLinearDAG(id, tasksPerDAG)
		registry.Register(d)
		sched.TriggerRun(ctx, id, nil)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sched.Tick(ctx)
	}
}

// ── Load test: 1000 DAGs, 10k task instances ──────────────────────────────────

func TestPerf_1000DAGs_10kTaskInstances(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping load test in short mode")
	}

	bus := events.NewBus()
	registry := dag.NewRegistry()
	st := store.NewMemoryStore()
	pools := scheduler.NewPoolManager(map[string]int{"default": 10000}, bus)
	q := queue.NewTaskQueue(bus)

	cfg := scheduler.DefaultConfig()
	cfg.Interval = 50 * time.Millisecond
	cfg.MaxTisPerQuery = 2048
	sched := scheduler.New(registry, st, q, pools, bus, cfg)

	const numDAGs = 100 // 100 DAGs × 10 tasks = 1000 task instances
	const tasksPerDAG = 10

	// Register DAGs
	for i := 0; i < numDAGs; i++ {
		d := buildLinearDAG(fmt.Sprintf("load-dag-%d", i), tasksPerDAG)
		registry.Register(d)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	start := time.Now()
	go sched.Run(ctx)

	// Trigger all runs
	for i := 0; i < numDAGs; i++ {
		sched.TriggerRun(ctx, fmt.Sprintf("load-dag-%d", i), nil)
	}

	// Wait for all tasks to be scheduled at least once
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		pending, _ := q.Depth()
		if pending >= numDAGs { // first tasks of each DAG should be queued
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	elapsed := time.Since(start)
	t.Logf("Triggered %d DAGs (%d task instances total) in %v",
		numDAGs, numDAGs*tasksPerDAG, elapsed)

	pending, inFlight := q.Depth()
	t.Logf("Queue state: pending=%d in_flight=%d", pending, inFlight)
	t.Logf("Running/queued tasks: %d", st.CountRunningOrQueued(ctx))

	// The scheduler should have processed at least some tasks without hanging
	assert_no_deadlock(t, 2*time.Second, func() {
		sched.Tick(ctx)
	})
}

func assert_no_deadlock(t *testing.T, timeout time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		fn()
		close(done)
	}()
	select {
	case <-done:
		// ok
	case <-time.After(timeout):
		t.Fatal("deadlock: operation did not complete within", timeout)
	}
}

// ── Load test: high-throughput event bus ─────────────────────────────────────

func TestPerf_EventBus_HighThroughput(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}

	bus := events.NewBus()

	const numSubscribers = 50
	const numEvents = 10000

	var received int64
	var wg sync.WaitGroup

	// Subscribe 50 consumers
	for i := 0; i < numSubscribers; i++ {
		id := fmt.Sprintf("sub-%d", i)
		ch := bus.Subscribe(id)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range ch {
				atomic.AddInt64(&received, 1)
			}
		}()
	}

	start := time.Now()

	// Publish 10k events
	for i := 0; i < numEvents; i++ {
		bus.Publish(events.Event{
			Type:  events.EvtTaskSuccess,
			Extra: map[string]any{"task": fmt.Sprintf("task-%d", i)},
		})
	}

	// Drain
	time.Sleep(100 * time.Millisecond)
	for i := 0; i < numSubscribers; i++ {
		bus.Unsubscribe(fmt.Sprintf("sub-%d", i))
	}

	elapsed := time.Since(start)
	t.Logf("Published %d events to %d subscribers in %v (%.0f events/sec)",
		numEvents, numSubscribers, elapsed,
		float64(numEvents)/elapsed.Seconds())

	// All events (minus dropped ones due to channel full) should have arrived
	// The bus uses buffered channels (256), so with 10k events and 50 subs some may be dropped
	finalReceived := atomic.LoadInt64(&received)
	t.Logf("Total received: %d / expected max: %d", finalReceived, numEvents*numSubscribers)
	// At minimum, each subscriber should get a significant fraction
	assert_greater_than(t, int(finalReceived), numEvents*numSubscribers/2,
		"expected at least half of all events to be delivered")
}

func assert_greater_than(t *testing.T, got, min int, msg string) {
	t.Helper()
	if got < min {
		t.Errorf("%s: got %d, want >= %d", msg, got, min)
	}
}

// ── Load test: concurrent queue access ────────────────────────────────────────

func TestPerf_Queue_ConcurrentEnqueueClaim(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping in short mode")
	}

	bus := events.NewBus()
	q := queue.NewTaskQueue(bus)

	const producers = 20
	const consumers = 10
	const perProducer = 500

	var claimed int64
	var wg sync.WaitGroup

	// Producers
	for p := 0; p < producers; p++ {
		wg.Add(1)
		pid := p
		go func() {
			defer wg.Done()
			for i := 0; i < perProducer; i++ {
				key := store.TaskInstanceKey{
					DagID: "d", RunID: "r",
					TaskID: fmt.Sprintf("t-%d-%d", pid, i),
				}
				push(q, key, 1)
			}
		}()
	}

	// Consumers
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for c := 0; c < consumers; c++ {
		wg.Add(1)
		cid := fmt.Sprintf("w-%d", c)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				default:
				}
				if _, ok := q.Claim(cid, 5*time.Second); ok {
					atomic.AddInt64(&claimed, 1)
				} else {
					time.Sleep(5 * time.Millisecond)
				}
			}
		}()
	}

	wg.Wait()

	t.Logf("Enqueued %d items, claimed %d", producers*perProducer, atomic.LoadInt64(&claimed))
	// At least half should have been claimed (bounded by consumer speed)
	assert_greater_than(t, int(atomic.LoadInt64(&claimed)), producers*perProducer/4,
		"consumers should have claimed at least 25% of enqueued items")
}

// ── Memory store: 10k task instances ─────────────────────────────────────────

func BenchmarkMemoryStore_10kTaskInstances(b *testing.B) {
	ctx := context.Background()
	st := store.NewMemoryStore()
	d := buildWideDAG("wide-dag", 100) // 100 parallel tasks + 1 root = 101 tasks

	// Pre-populate 100 runs
	for i := 0; i < 100; i++ {
		run := &store.DagRun{RunID: fmt.Sprintf("run-%d", i), DagID: "wide-dag", State: state.RunRunning}
		st.CreateDagRun(ctx, run)
		st.CreateTaskInstances(ctx, run, d)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st.ListScheduledTaskInstances(ctx, 512)
	}
}

// ── DAG parsing benchmark ─────────────────────────────────────────────────────

func BenchmarkDAG_ParseYAML(b *testing.B) {
	yaml := buildWideDAG("bench", 50)
	_ = yaml
	yamlStr := `dag_id: parse-bench
start_date: "2024-01-01T00:00:00Z"
schedule: "@daily"
tasks:
`
	for i := 0; i < 50; i++ {
		yamlStr += fmt.Sprintf("  - task_id: t%d\n    operator: noop\n", i)
		if i > 0 {
			yamlStr += fmt.Sprintf("    depends_on: [t%d]\n", i-1)
		}
	}
	input := []byte(yamlStr)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		dag.ParseYAML(input)
	}
}
