# CLAUDE CODE PROMPT — DAG Job Scheduler with Dependencies

## Project Mission

Build an Airflow-style DAG job scheduler from scratch:
- **Backend: Go** — DAG parsing + Kahn's topological sort + cycle detection, scheduler tick loop, all 11 Airflow trigger rules, task state machine, priority task queue with leases, local + remote executors, worker heartbeat/registration, Reaper for zombie detection, exponential backoff with jitter, XCom, pools, dead letter queue
- **Frontend: React + TypeScript + Vite + React Flow (@xyflow/react) + dagre** — live DAG canvas with real-time node state colors, run history grid, task drawer with trigger-rule trace, log streaming, Gantt chart, worker fleet view

**Read `scheduler-SPEC.md` and `scheduler-CHECKLIST.md` before writing any code.**
**Phases 1–4 are pure logic. Every unit test in those phases must pass before the scheduler loop is written.**

---

## Phase 0 — Bootstrap

```bash
go mod init dag-scheduler
go get gopkg.in/yaml.v3 github.com/robfig/cron/v3 github.com/gorilla/websocket \
       github.com/go-chi/chi/v5 github.com/fsnotify/fsnotify \
       modernc.org/sqlite github.com/stretchr/testify/assert \
       golang.org/x/sync/errgroup

cd frontend
bun create vite . --template react-ts
bun add @xyflow/react @dagrejs/dagre @tanstack/react-query react-router-dom \
        zustand clsx lucide-react d3-scale d3-axis d3-time-format
bun add -d tailwindcss postcss autoprefixer @types/d3-scale @types/d3-axis
bunx tailwindcss init -p
```

`frontend/vite.config.ts`:
```typescript
export default defineConfig({
  plugins: [react()],
  server: {
    port: 5173,
    proxy: {
      '/api': 'http://localhost:8080',
      '/ws':  { target: 'ws://localhost:8080', ws: true },
    },
  },
});
```

---

## Phase 1 — DAG Graph: Kahn's Algorithm + Cycle Detection

**This must be exactly right.** Everything downstream depends on a correct topological order.

```go
// internal/dag/graph.go
package dag

import (
    "errors"
    "fmt"
    "sort"
)

var ErrCycleDetected = errors.New("dag contains a cycle")

func (d *DAG) BuildGraph() error {
    d.taskMap    = make(map[string]*TaskDef, len(d.Tasks))
    d.upstream   = make(map[string][]string)
    d.downstream = make(map[string][]string)

    for i := range d.Tasks {
        t := &d.Tasks[i]
        if t.TaskID == "" { return errors.New("task with empty task_id") }
        if _, dup := d.taskMap[t.TaskID]; dup {
            return fmt.Errorf("duplicate task_id %q", t.TaskID)
        }
        d.taskMap[t.TaskID] = t
    }

    for _, t := range d.Tasks {
        for _, up := range t.DependsOn {
            if _, ok := d.taskMap[up]; !ok {
                return fmt.Errorf("task %q depends on unknown task %q", t.TaskID, up)
            }
            if up == t.TaskID {
                return fmt.Errorf("%w: self-loop on task %q", ErrCycleDetected, t.TaskID)
            }
            d.upstream[t.TaskID] = append(d.upstream[t.TaskID], up)
            d.downstream[up]     = append(d.downstream[up], t.TaskID)
        }
    }

    // Kahn's algorithm. Deterministic tie-break via sorted ready queue so that
    // the topological order is REPRODUCIBLE across runs — this matters because
    // the scheduler walks tasks in topo order and we want deterministic tests.
    inDegree := make(map[string]int, len(d.Tasks))
    for _, t := range d.Tasks {
        inDegree[t.TaskID] = len(d.upstream[t.TaskID])
    }

    ready := make([]string, 0, len(d.Tasks))
    for id, deg := range inDegree {
        if deg == 0 { ready = append(ready, id) }
    }
    sort.Strings(ready)

    order := make([]string, 0, len(d.Tasks))
    for len(ready) > 0 {
        n := ready[0]
        ready = ready[1:]
        order = append(order, n)

        for _, down := range d.downstream[n] {
            inDegree[down]--
            if inDegree[down] == 0 {
                ready = append(ready, down)
            }
        }
        sort.Strings(ready) // keep deterministic
    }

    if len(order) != len(d.Tasks) {
        cycle := d.findCycle()
        return fmt.Errorf("%w: %v", ErrCycleDetected, cycle)
    }

    d.topoOrder = order
    return nil
}

// findCycle: DFS with white/gray/black coloring. When we hit a GRAY node we've
// found a back edge — the cycle is the stack slice from that node onward.
func (d *DAG) findCycle() []string {
    const (white, gray, black = 0, 1, 2)
    color := make(map[string]int, len(d.Tasks))
    var stack []string
    var cycle []string

    var dfs func(string) bool
    dfs = func(n string) bool {
        color[n] = gray
        stack = append(stack, n)
        for _, down := range d.downstream[n] {
            if color[down] == gray {
                for i, s := range stack {
                    if s == down {
                        cycle = append([]string{}, stack[i:]...)
                        break
                    }
                }
                cycle = append(cycle, down) // close the loop for readability
                return true
            }
            if color[down] == white && dfs(down) { return true }
        }
        color[n] = black
        stack = stack[:len(stack)-1]
        return false
    }

    for _, t := range d.Tasks {
        if color[t.TaskID] == white && dfs(t.TaskID) { return cycle }
    }
    return nil
}

func (d *DAG) TopoOrder() []string        { return d.topoOrder }
func (d *DAG) Upstream(id string) []string   { return d.upstream[id] }
func (d *DAG) Downstream(id string) []string { return d.downstream[id] }
func (d *DAG) Task(id string) *TaskDef       { return d.taskMap[id] }

func (d *DAG) LeafTasks() []string {
    var leaves []string
    for _, t := range d.Tasks {
        if len(d.downstream[t.TaskID]) == 0 { leaves = append(leaves, t.TaskID) }
    }
    sort.Strings(leaves)
    return leaves
}
```

**Tests that must pass before Phase 2:**

```go
func TestGraph_TopoSortDeterministic(t *testing.T) {
    yamlSrc := `
dag_id: t
start_date: "2026-01-01T00:00:00Z"
tasks:
  - {task_id: d, depends_on: [b, c]}
  - {task_id: b, depends_on: [a]}
  - {task_id: c, depends_on: [a]}
  - {task_id: a}
`
    d1, err := ParseYAML([]byte(yamlSrc)); require.NoError(t, err)
    d2, err := ParseYAML([]byte(yamlSrc)); require.NoError(t, err)
    assert.Equal(t, d1.TopoOrder(), d2.TopoOrder(), "topo order must be deterministic")
    assert.Equal(t, []string{"a", "b", "c", "d"}, d1.TopoOrder())
}

func TestGraph_CycleDetected(t *testing.T) {
    yamlSrc := `
dag_id: t
start_date: "2026-01-01T00:00:00Z"
tasks:
  - {task_id: a, depends_on: [c]}
  - {task_id: b, depends_on: [a]}
  - {task_id: c, depends_on: [b]}
`
    _, err := ParseYAML([]byte(yamlSrc))
    require.ErrorIs(t, err, ErrCycleDetected)
    // The error must name all three tasks so the user can actually fix it
    assert.Contains(t, err.Error(), "a")
    assert.Contains(t, err.Error(), "b")
    assert.Contains(t, err.Error(), "c")
}
```

---

## Phase 3 — Trigger Rules (the correctness core)

```go
// internal/scheduler/triggerrule.go

func EvaluateTriggerRule(rule TriggerRule, c UpstreamCounts) TriggerDecision {
    switch rule {

    case TriggerAllSuccess:
        if c.Success == c.Total { return DecisionRun }
        // IMPORTANT ORDERING: check failure BEFORE skip.
        // Airflow: if a skip and a failure are both observed in the same
        // scheduler evaluation, upstream_failed wins.
        if c.Failed > 0 || c.UpstreamFailed > 0 { return DecisionUpstreamFailed }
        if c.Skipped > 0 { return DecisionSkip }
        return DecisionWait

    case TriggerAllFailed:
        if c.Failed+c.UpstreamFailed == c.Total { return DecisionRun }
        if c.Success > 0 { return DecisionSkip }
        if c.Done == c.Total { return DecisionSkip }
        return DecisionWait

    case TriggerAllDone:
        if c.Done == c.Total { return DecisionRun }
        return DecisionWait

    case TriggerAllDoneMinOneSuccess:
        if c.Done != c.Total { return DecisionWait }
        if c.Success >= 1 { return DecisionRun }
        return DecisionSkip

    case TriggerOneSuccess:
        // Fires as soon as ONE succeeds — does not wait for the others
        if c.Success >= 1 { return DecisionRun }
        if c.Done == c.Total { return DecisionSkip }
        return DecisionWait

    case TriggerOneFailed:
        if c.Failed+c.UpstreamFailed >= 1 { return DecisionRun }
        if c.Done == c.Total { return DecisionSkip }
        return DecisionWait

    case TriggerOneDone:
        if c.Success+c.Failed >= 1 { return DecisionRun }
        return DecisionWait

    case TriggerNoneFailed:
        if c.Failed > 0 || c.UpstreamFailed > 0 { return DecisionUpstreamFailed }
        if c.Done == c.Total { return DecisionRun } // all success and/or skipped
        return DecisionWait

    case TriggerNoneFailedMinOneSuccess:
        if c.Failed > 0 || c.UpstreamFailed > 0 { return DecisionUpstreamFailed }
        if c.Done != c.Total { return DecisionWait }
        if c.Success >= 1 { return DecisionRun }
        return DecisionSkip

    case TriggerNoneSkipped:
        if c.Skipped > 0 { return DecisionSkip }
        if c.Done == c.Total { return DecisionRun }
        return DecisionWait

    case TriggerAlways:
        return DecisionRun

    default:
        return DecisionWait
    }
}
```

**Table-driven test — 132 assertions, all must pass:**

```go
func TestTrigger_TableDriven(t *testing.T) {
    cases := []struct {
        name  string
        rule  TriggerRule
        c     UpstreamCounts
        want  TriggerDecision
    }{
        // all_success
        {"all_success/all ok",     TriggerAllSuccess, UpstreamCounts{3,3,0,0,0,3}, DecisionRun},
        {"all_success/one failed", TriggerAllSuccess, UpstreamCounts{3,2,1,0,0,3}, DecisionUpstreamFailed},
        {"all_success/one skip",   TriggerAllSuccess, UpstreamCounts{3,2,0,0,1,3}, DecisionSkip},
        {"all_success/skip+fail",  TriggerAllSuccess, UpstreamCounts{3,1,1,0,1,3}, DecisionUpstreamFailed},
        {"all_success/partial",    TriggerAllSuccess, UpstreamCounts{3,1,0,0,0,1}, DecisionWait},

        // all_done — runs no matter what, as long as everything is terminal
        {"all_done/mixed",         TriggerAllDone, UpstreamCounts{3,1,1,0,1,3}, DecisionRun},
        {"all_done/partial",       TriggerAllDone, UpstreamCounts{3,1,0,0,0,1}, DecisionWait},

        // one_success — fires early
        {"one_success/early",      TriggerOneSuccess, UpstreamCounts{3,1,0,0,0,1}, DecisionRun},
        {"one_success/none",       TriggerOneSuccess, UpstreamCounts{3,0,3,0,0,3}, DecisionSkip},

        // none_failed_min_one_success
        {"nfmos/all skipped",      TriggerNoneFailedMinOneSuccess, UpstreamCounts{2,0,0,0,2,2}, DecisionSkip},
        {"nfmos/one ok one skip",  TriggerNoneFailedMinOneSuccess, UpstreamCounts{2,1,0,0,1,2}, DecisionRun},
        {"nfmos/one failed",       TriggerNoneFailedMinOneSuccess, UpstreamCounts{2,1,1,0,0,2}, DecisionUpstreamFailed},

        // ... extend to cover all 11 rules × edge cases
    }
    for _, tc := range cases {
        t.Run(tc.name, func(t *testing.T) {
            got := EvaluateTriggerRule(tc.rule, tc.c)
            assert.Equal(t, tc.want, got)
        })
    }
}
```

---

## Phase 4 — Retry with Exponential Backoff + Full Jitter

```go
// internal/scheduler/retry.go

// NextRetryDelay implements exponential backoff with FULL JITTER.
// Full jitter (random in [0, exp)) is superior to equal jitter or no jitter for
// preventing thundering herd: when 100 tasks fail simultaneously against a
// recovering service, full jitter spreads their retries evenly.
//
// attempt is 1-indexed: attempt=1 is the first retry.
func NextRetryDelay(base time.Duration, attempt int, backoff bool, max time.Duration) time.Duration {
    if !backoff { return base }
    if attempt < 1 { attempt = 1 }

    exp := float64(base) * math.Pow(2, float64(attempt-1))
    if max > 0 && time.Duration(exp) > max { exp = float64(max) }

    jittered := rand.Float64() * exp

    // Floor at 10% so we never retry effectively instantly
    if floor := exp * 0.1; jittered < floor { jittered = floor }

    return time.Duration(jittered)
}
```

```go
func TestRetry_JitterBounds(t *testing.T) {
    base := 30 * time.Second
    for i := 0; i < 1000; i++ {
        d := NextRetryDelay(base, 3, true, 10*time.Minute)
        exp := float64(base) * 4 // 2^(3-1)
        assert.GreaterOrEqual(t, float64(d), exp*0.1)
        assert.Less(t, float64(d), exp)
    }
}

func TestRetry_CappedAtMax(t *testing.T) {
    d := NextRetryDelay(30*time.Second, 20, true, 10*time.Minute)
    assert.LessOrEqual(t, d, 10*time.Minute)
}
```

---

## Phase 6 — Task Queue with Leases

The lease mechanism is what makes at-least-once delivery work.

```go
// internal/queue/queue.go

var (
    ErrNotInFlight    = errors.New("task not in flight")
    ErrNotLeaseOwner  = errors.New("worker does not own this lease")
)

func (q *TaskQueue) Claim(workerID string, leaseDuration time.Duration) (*QueuedTask, bool) {
    q.mu.Lock()
    defer q.mu.Unlock()
    if q.pending.Len() == 0 { return nil, false }

    t := heap.Pop(q.pending).(*QueuedTask)
    now := time.Now()
    t.ClaimedBy  = workerID
    t.ClaimedAt  = now
    t.LeaseUntil = now.Add(leaseDuration)
    q.inFlight[t.TIKey] = t

    q.bus.Publish(events.Event{Type: events.EvtTaskClaimed, Extra: map[string]any{
        "task": t.TIKey.String(), "worker": workerID,
        "lease_until": t.LeaseUntil.UnixMilli(),
    }})
    return t, true
}

func (q *TaskQueue) ExtendLease(key TaskInstanceKey, workerID string, d time.Duration) error {
    q.mu.Lock()
    defer q.mu.Unlock()
    t, ok := q.inFlight[key]
    if !ok { return ErrNotInFlight }
    if t.ClaimedBy != workerID { return ErrNotLeaseOwner }
    t.LeaseUntil = time.Now().Add(d)
    return nil
}

func (q *TaskQueue) Ack(key TaskInstanceKey, workerID string) error {
    q.mu.Lock()
    defer q.mu.Unlock()
    t, ok := q.inFlight[key]
    if !ok { return ErrNotInFlight }
    if t.ClaimedBy != workerID { return ErrNotLeaseOwner }
    delete(q.inFlight, key)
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
```

**Concurrency test that must pass:**

```go
func TestQueue_LeaseExclusivity(t *testing.T) {
    q := NewTaskQueue(&noopBus{})
    for i := 0; i < 100; i++ {
        q.Push(&QueuedTask{TIKey: TaskInstanceKey{TaskID: fmt.Sprintf("t%d", i)}})
    }

    var mu sync.Mutex
    claimed := make(map[string]string) // taskID -> workerID
    var wg sync.WaitGroup

    for w := 0; w < 10; w++ {
        wg.Add(1)
        go func(workerID string) {
            defer wg.Done()
            for {
                task, ok := q.Claim(workerID, time.Minute)
                if !ok { return }
                mu.Lock()
                if prev, dup := claimed[task.TIKey.TaskID]; dup {
                    t.Errorf("task %s claimed by both %s and %s",
                        task.TIKey.TaskID, prev, workerID)
                }
                claimed[task.TIKey.TaskID] = workerID
                mu.Unlock()
            }
        }(fmt.Sprintf("w%d", w))
    }
    wg.Wait()
    assert.Len(t, claimed, 100, "every task claimed exactly once")
}
```

---

## Phase 8 — Scheduler Tick Loop

The dependency evaluation step is the most important part. **Walk in topological order** so upstream decisions propagate within a single tick instead of taking one tick per DAG level.

```go
// internal/scheduler/scheduler.go

func (s *Scheduler) scheduleDagRun(ctx context.Context, run *store.DagRun) error {
    d, ok := s.registry.Get(run.DagID)
    if !ok { return fmt.Errorf("dag %s not in registry", run.DagID) }

    tis, err := s.store.ListTaskInstances(ctx, run.DagID, run.RunID)
    if err != nil { return err }

    byID := make(map[string]*store.TaskInstance, len(tis))
    stateByTask := make(map[string]state.TaskState, len(tis))
    for _, ti := range tis {
        byID[ti.TaskID] = ti
        stateByTask[ti.TaskID] = ti.State
    }

    // CRITICAL: topological order means a task's upstream decisions made
    // earlier in THIS loop are already reflected in stateByTask.
    for _, taskID := range d.TopoOrder() {
        ti := byID[taskID]
        if ti == nil || ti.State != state.StateNone { continue }

        task := d.Task(taskID)
        upstreamIDs := d.Upstream(taskID)

        if len(upstreamIDs) == 0 {
            s.transition(ctx, ti, state.StateScheduled, "root task")
            stateByTask[taskID] = state.StateScheduled
            continue
        }

        counts := tallyUpstream(upstreamIDs, stateByTask)
        decision := EvaluateTriggerRule(task.TriggerRule, counts)

        s.bus.Publish(events.Event{Type: events.EvtTriggerEvaluated, Extra: map[string]any{
            "dag_id": run.DagID, "run_id": run.RunID, "task_id": taskID,
            "rule": string(task.TriggerRule),
            "counts": counts,
            "decision": decision.String(),
        }})

        if decision == DecisionRun && task.DependsOnPast {
            ok, err := s.store.PreviousRunTaskSucceeded(ctx, run.DagID, taskID, run.LogicalDate)
            if err != nil { return err }
            if !ok { continue } // stay NONE; re-evaluate next tick
        }

        switch decision {
        case DecisionRun:
            s.transition(ctx, ti, state.StateScheduled,
                fmt.Sprintf("trigger_rule %s satisfied", task.TriggerRule))
            stateByTask[taskID] = state.StateScheduled
        case DecisionSkip:
            s.transition(ctx, ti, state.StateSkipped, "upstream skipped or rule unsatisfiable")
            stateByTask[taskID] = state.StateSkipped
        case DecisionUpstreamFailed:
            s.transition(ctx, ti, state.StateUpstreamFailed, "upstream failure")
            stateByTask[taskID] = state.StateUpstreamFailed
        case DecisionWait:
            // no-op
        }
    }
    return nil
}
```

### Critical section: enqueue with all three concurrency limits

```go
func (s *Scheduler) enqueueReadyTasks(ctx context.Context) error {
    s.pools.Lock()
    defer s.pools.Unlock()

    globalSlots := s.cfg.Parallelism - s.store.CountRunningOrQueued(ctx)
    if globalSlots <= 0 { return nil }

    candidates, err := s.store.ListScheduledTaskInstances(ctx, s.cfg.MaxTisPerQuery)
    if err != nil { return err }

    sort.SliceStable(candidates, func(i, j int) bool {
        if candidates[i].Priority != candidates[j].Priority {
            return candidates[i].Priority > candidates[j].Priority
        }
        return candidates[i].LogicalDate.Before(candidates[j].LogicalDate)
    })

    dagActive := make(map[string]int)
    enqueued := 0

    for _, ti := range candidates {
        if enqueued >= globalSlots { break }
        d, ok := s.registry.Get(ti.DagID)
        if !ok { continue }

        if _, seen := dagActive[ti.DagID]; !seen {
            n, _ := s.store.CountRunningTasksInDag(ctx, ti.DagID)
            dagActive[ti.DagID] = n
        }
        if dagActive[ti.DagID] >= d.MaxActiveTasks { continue }

        if !s.pools.TryAcquire(ti.Pool) { continue }

        s.transition(ctx, ti, state.StateQueued, "slot acquired")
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
```

---

## Phase 13 — Reaper (makes at-least-once real)

```go
// internal/scheduler/reaper.go

func (r *Reaper) reap(ctx context.Context) {
    // 1. Workers whose heartbeat went stale
    r.workers.DetectDeadWorkers(r.cfg.WorkerHeartbeatTimeout)

    // 2. Expired leases — this covers BOTH crashed workers AND wedged tasks
    for _, t := range r.queue.ExpiredLeases(time.Now()) {
        ti, err := r.store.GetTaskInstance(ctx, t.TIKey)
        if err != nil { continue }

        r.bus.Publish(events.Event{Type: events.EvtZombieDetected, Extra: map[string]any{
            "task": t.TIKey.String(), "worker": t.ClaimedBy,
            "lease_expired_at": t.LeaseUntil.UnixMilli(),
        }})

        r.pools.Release(ti.Pool)

        if ti.TryNumber < ti.MaxRetries {
            delay := NextRetryDelay(ti.RetryDelay, ti.TryNumber+1, ti.RetryBackoff, ti.RetryBackoffMax)
            r.store.SetNextRetryAt(ctx, t.TIKey, time.Now().Add(delay))
            r.store.TransitionTask(ctx, t.TIKey, state.StateUpForRetry,
                fmt.Sprintf("zombie: lease expired (worker %s)", t.ClaimedBy))
        } else {
            r.store.TransitionTask(ctx, t.TIKey, state.StateFailed, "zombie: retries exhausted")
            r.store.PushToDeadLetter(ctx, t.TIKey, "lease expired, retries exhausted")
        }
    }

    // 3. Stuck in QUEUED (worker never claimed)
    stuck, _ := r.store.ListStuckQueuedTasks(ctx, r.cfg.QueuedTaskTimeout)
    for _, ti := range stuck {
        r.pools.Release(ti.Pool)
        r.store.TransitionTask(ctx, ti.Key(), state.StateUpForRetry, "stuck in queued")
    }

    // 4. Exceeded execution_timeout while RUNNING
    timedOut, _ := r.store.ListTimedOutRunningTasks(ctx)
    for _, ti := range timedOut {
        r.bus.Publish(events.Event{Type: events.EvtTaskTimeout, Extra: map[string]any{
            "task": ti.Key().String(), "timeout": ti.ExecutionTimeout.String(),
        }})
        r.pools.Release(ti.Pool)
        r.store.TransitionTask(ctx, ti.Key(), state.StateUpForRetry, "execution timeout")
    }
}
```

---

## Frontend — React Flow + dagre

### The dagre gotcha (get this wrong and every node overlaps)

```typescript
// frontend/src/lib/layout.ts
import dagre from '@dagrejs/dagre';
import { Position, type Node, type Edge } from '@xyflow/react';

const NODE_WIDTH = 200;
const NODE_HEIGHT = 64;

export function getLayoutedElements(
  nodes: Node[],
  edges: Edge[],
  direction: 'TB' | 'LR' = 'LR',
): { nodes: Node[]; edges: Edge[] } {
  const g = new dagre.graphlib.Graph();
  g.setDefaultEdgeLabel(() => ({}));
  g.setGraph({ rankdir: direction, nodesep: 40, ranksep: 90 });

  nodes.forEach((n) => g.setNode(n.id, { width: NODE_WIDTH, height: NODE_HEIGHT }));
  edges.forEach((e) => g.setEdge(e.source, e.target));

  dagre.layout(g);

  const isHorizontal = direction === 'LR';
  const layoutedNodes = nodes.map((n) => {
    const p = g.node(n.id);
    return {
      ...n,
      targetPosition: isHorizontal ? Position.Left : Position.Top,
      sourcePosition: isHorizontal ? Position.Right : Position.Bottom,
      // ⚠️ dagre returns CENTER coordinates; React Flow expects TOP-LEFT.
      // Forgetting this subtraction is the #1 React Flow + dagre bug.
      position: { x: p.x - NODE_WIDTH / 2, y: p.y - NODE_HEIGHT / 2 },
    };
  });

  return { nodes: layoutedNodes, edges };
}
```

### DAG Canvas with live WebSocket state updates

```typescript
// frontend/src/components/DagCanvas.tsx
import { ReactFlow, Background, Controls, MiniMap, useNodesState, useEdgesState } from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import { TaskNode } from './TaskNode';
import { getLayoutedElements } from '../lib/layout';
import { useEventStore } from '../store/events';
import { useDagGraph } from '../api/queries';

const nodeTypes = { task: TaskNode };

export function DagCanvas({ dagId, runId }: { dagId: string; runId?: string }) {
  const { data: graph } = useDagGraph(dagId, runId);
  const [nodes, setNodes, onNodesChange] = useNodesState<TaskNodeData>([]);
  const [edges, setEdges, onEdgesChange] = useEdgesState([]);
  const [direction, setDirection] = useState<'LR' | 'TB'>('LR');

  // Initial load + layout
  useEffect(() => {
    if (!graph) return;
    const rfNodes: Node[] = graph.nodes.map((n) => ({
      id: n.id,
      type: 'task',
      position: { x: 0, y: 0 }, // dagre overwrites
      data: {
        taskId: n.id, operator: n.operator, state: n.state,
        triggerRule: n.triggerRule, tryNumber: n.tryNumber,
        maxRetries: n.maxRetries, duration: n.duration,
      },
    }));
    const rfEdges: Edge[] = graph.edges.map((e) => ({
      id: `${e.source}->${e.target}`,
      source: e.source, target: e.target,
      animated: false,
      style: { stroke: '#475569', strokeWidth: 2 },
    }));
    const laid = getLayoutedElements(rfNodes, rfEdges, direction);
    setNodes(laid.nodes);
    setEdges(laid.edges);
  }, [graph, direction, setNodes, setEdges]);

  // Live updates: WS events mutate node data in place (no re-layout — positions stay stable)
  const taskStates = useEventStore((s) => s.taskStates[`${dagId}:${runId}`]);
  useEffect(() => {
    if (!taskStates) return;
    setNodes((prev) =>
      prev.map((n) => {
        const update = taskStates[n.id];
        if (!update) return n;
        return { ...n, data: { ...n.data, ...update } };
      }),
    );
    // Animate edges whose SOURCE is currently running
    setEdges((prev) =>
      prev.map((e) => ({
        ...e,
        animated: taskStates[e.source]?.state === 'running',
        style: {
          ...e.style,
          stroke: taskStates[e.source]?.state === 'skipped' ? '#64748b' : '#475569',
          strokeDasharray: taskStates[e.source]?.state === 'skipped' ? '6 4' : undefined,
        },
      })),
    );
  }, [taskStates, setNodes, setEdges]);

  return (
    <div className="h-full w-full">
      <ReactFlow
        nodes={nodes} edges={edges}
        onNodesChange={onNodesChange} onEdgesChange={onEdgesChange}
        nodeTypes={nodeTypes}
        fitView
        proOptions={{ hideAttribution: false }}
      >
        <Background color="#1e293b" gap={20} />
        <Controls />
        <MiniMap nodeColor={(n) => STATE_HEX[(n.data as TaskNodeData).state]} />
      </ReactFlow>
    </div>
  );
}
```

### WebSocket → zustand store

```typescript
// frontend/src/store/events.ts
import { create } from 'zustand';

interface EventState {
  taskStates: Record<string, Record<string, Partial<TaskNodeData>>>; // "dagId:runId" -> taskId -> patch
  triggerTraces: Record<string, TriggerTrace>;                        // "dagId:runId:taskId"
  applyEvent: (e: SchedulerEvent) => void;
}

export const useEventStore = create<EventState>((set) => ({
  taskStates: {},
  triggerTraces: {},
  applyEvent: (e) =>
    set((s) => {
      const { dag_id, run_id, task_id } = e.extra ?? {};
      if (!dag_id || !run_id || !task_id) return s;
      const runKey = `${dag_id}:${run_id}`;

      if (e.type === 'trigger_evaluated') {
        return {
          ...s,
          triggerTraces: {
            ...s.triggerTraces,
            [`${runKey}:${task_id}`]: {
              rule: e.extra.rule, counts: e.extra.counts, decision: e.extra.decision,
            },
          },
        };
      }

      const stateMap: Partial<Record<SchedulerEvent['type'], TaskState>> = {
        task_scheduled: 'scheduled',
        task_queued: 'queued',
        task_started: 'running',
        task_success: 'success',
        task_failed: 'failed',
        task_skipped: 'skipped',
        task_upstream_failed: 'upstream_failed',
        task_retry: 'up_for_retry',
      };
      const newState = stateMap[e.type];
      if (!newState) return s;

      return {
        ...s,
        taskStates: {
          ...s.taskStates,
          [runKey]: {
            ...(s.taskStates[runKey] ?? {}),
            [task_id]: {
              ...(s.taskStates[runKey]?.[task_id] ?? {}),
              state: newState,
              tryNumber: e.extra.try_number ?? s.taskStates[runKey]?.[task_id]?.tryNumber,
              duration: e.extra.duration_ms,
            },
          },
        },
      };
    }),
}));
```

---

## Integration Tests

### TestE2E_UpstreamFailurePropagates

```go
func TestE2E_UpstreamFailurePropagates(t *testing.T) {
    // DAG:  a -> b(fails) -> c(all_success)
    //         \-> cleanup(all_done)
    yamlSrc := `
dag_id: prop
start_date: "2026-01-01T00:00:00Z"
schedule: ""
default_args: {retries: 0}
tasks:
  - {task_id: a, operator: noop}
  - {task_id: b, operator: shell, config: {command: "exit 1"}, depends_on: [a]}
  - {task_id: c, operator: noop, depends_on: [b]}
  - {task_id: cleanup, operator: noop, depends_on: [b], trigger_rule: all_done}
`
    env := newTestEnv(t, yamlSrc)
    defer env.Stop()

    runID := env.TriggerRun("prop")
    env.WaitForRunTerminal("prop", runID, 10*time.Second)

    assert.Equal(t, state.StateSuccess,        env.TaskState("prop", runID, "a"))
    assert.Equal(t, state.StateFailed,         env.TaskState("prop", runID, "b"))
    assert.Equal(t, state.StateUpstreamFailed, env.TaskState("prop", runID, "c"))
    assert.Equal(t, state.StateSuccess,        env.TaskState("prop", runID, "cleanup"),
        "all_done cleanup must run even though upstream failed")
    assert.Equal(t, store.RunFailed, env.RunState("prop", runID))
}
```

### TestE2E_WorkerCrashRecovery

```go
func TestE2E_WorkerCrashRecovery(t *testing.T) {
    yamlSrc := `
dag_id: crash
start_date: "2026-01-01T00:00:00Z"
schedule: ""
default_args: {retries: 2, retry_delay: "100ms"}
tasks:
  - {task_id: slow, operator: shell, config: {command: "sleep 2; echo done"}}
`
    env := newTestEnvWithLease(t, yamlSrc, 500*time.Millisecond) // short lease
    defer env.Stop()

    runID := env.TriggerRun("crash")

    // Wait until the task is claimed and running
    env.WaitForTaskState("crash", runID, "slow", state.StateRunning, 3*time.Second)

    // Simulate worker death: stop heartbeats without acking
    env.KillWorker()

    // Reaper should detect the expired lease and requeue
    env.WaitForEvent(events.EvtZombieDetected, 5*time.Second)

    // A fresh worker picks it up and completes it
    env.StartWorker()
    env.WaitForRunTerminal("crash", runID, 15*time.Second)

    assert.Equal(t, state.StateSuccess, env.TaskState("crash", runID, "slow"))
    ti := env.TaskInstance("crash", runID, "slow")
    assert.GreaterOrEqual(t, ti.TryNumber, 1, "zombie requeue should have incremented try_number")
}
```

### TestE2E_ParallelismRespected

```go
func TestE2E_ParallelismRespected(t *testing.T) {
    // 10 independent tasks, parallelism = 2
    var tasks strings.Builder
    for i := 0; i < 10; i++ {
        fmt.Fprintf(&tasks, "  - {task_id: t%d, operator: shell, config: {command: \"sleep 0.3\"}}\n", i)
    }
    yamlSrc := "dag_id: par\nstart_date: \"2026-01-01T00:00:00Z\"\nschedule: \"\"\ntasks:\n" + tasks.String()

    env := newTestEnvWithParallelism(t, yamlSrc, 2)
    defer env.Stop()

    runID := env.TriggerRun("par")

    // Sample concurrency every 20ms while the run is active
    maxSeen := 0
    done := make(chan struct{})
    go func() {
        tk := time.NewTicker(20 * time.Millisecond)
        defer tk.Stop()
        for {
            select {
            case <-done: return
            case <-tk.C:
                n := env.CountInState("par", runID, state.StateRunning)
                if n > maxSeen { maxSeen = n }
            }
        }
    }()

    env.WaitForRunTerminal("par", runID, 20*time.Second)
    close(done)

    assert.LessOrEqual(t, maxSeen, 2, "never exceed parallelism=2, saw %d", maxSeen)
    assert.Equal(t, store.RunSuccess, env.RunState("par", runID))
}
```

---

## Correctness Invariants to Verify

1. **Acyclicity** — `TestGraph_CycleDetected` names the exact cycle path
2. **Deterministic topo order** — `TestGraph_TopoSortDeterministic` passes across repeated parses
3. **All 11 trigger rules** — `TestTrigger_TableDriven` (132 assertions) fully green
4. **State machine validity** — no transition outside `validTransitions` ever applied
5. **Lease exclusivity** — `TestQueue_LeaseExclusivity` with 10 concurrent workers, zero double-claims
6. **At-least-once** — `TestE2E_WorkerCrashRecovery`: killed worker's task still completes
7. **Retry bound** — task executes at most `max_retries + 1` times, then lands in DLQ
8. **Parallelism** — `TestE2E_ParallelismRespected`: sampled concurrency never exceeds the limit
9. **Skip propagation** — untaken branch descendants reach `SKIPPED`, never stay `NONE`
10. **Race free** — `go test ./... -race -count=3` zero data races

---

## Code Standards

**Go**
- Every goroutine takes `context.Context` and exits on `ctx.Done()`
- The scheduler is a **single** goroutine — all state mutations serialized through the tick loop; no concurrent scheduler instances in v1
- Pool acquisition and task enqueueing happen inside one critical section (`pools.Lock()`), mirroring Airflow's row-lock approach
- `EventBus.Publish` is non-blocking: `select { case ch <- evt: default: }` — never block the scheduler on a slow WebSocket client
- Always release the pool slot on **every** terminal path: success, failure, retry, zombie reap, timeout. A leaked slot silently reduces throughput forever.
- `TransitionTask` validates against `validTransitions` and returns an error on invalid transitions — never silently apply
- Worker protocol is idempotent: `try_number` is part of `TaskInstanceKey`, so a duplicate `complete` for an old try is detectable and ignorable

**TypeScript / React**
- Strict mode; no `any`
- Never re-run dagre layout on state updates — only on graph structure change. Re-layouting on every WS event makes nodes jump around and is unusable.
- Node data updates are shallow-merged patches so React Flow's internal position state is preserved
- TanStack Query for server state; zustand only for the WS event stream
- Keep the state→color mapping in exactly one place, mirrored between `state.Color()` in Go and `STATE_HEX` in TS

---

## Startup

```bash
# Terminal 1 — backend (scheduler + local executor + API)
make run

# Terminal 2 — frontend
cd frontend && bun run dev      # http://localhost:5173

# Terminal 3 — optional remote worker
make run-worker WORKER_ID=w1 CAPACITY=4

# Terminal 4 — tests
make test-race
```

Open `http://localhost:5173`.

**Run `trigger_rules` first** — it's the clearest demonstration of the hardest semantics: one DAG where a single upstream failure produces six *different* downstream outcomes depending on each task's trigger rule. Watch all six nodes settle into different colors simultaneously, then click each one to see the exact `UpstreamCounts` and decision in the Task Drawer.

**Then run `worker_crash`** — kill a worker from the Worker Fleet view mid-task, watch its heartbeat indicator go red, see `zombie_detected` fire in the event feed, and watch the task get requeued and complete on a different worker. That's at-least-once semantics made visible.

**Then run `retry_storm`** — the Gantt chart makes exponential backoff obvious: the gaps between retry bars roughly double each attempt, with jitter visible as the variation between concurrent retrying tasks.
