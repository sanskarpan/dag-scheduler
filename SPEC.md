# SPEC.md — DAG Job Scheduler with Dependencies (Airflow-lite)

> **Backend:** Go 1.22+ (scheduler, executor, worker pool, gRPC-style transport)
> **Frontend:** Bun + React 18 + TypeScript + Vite + **React Flow (@xyflow/react)** + dagre + TanStack Query + Tailwind

---

## §1 Language & Stack Decision

### Backend: Go ✅

Go is the ideal backend for this project — better fit than any of the previous four projects:

| Requirement | Why Go wins |
|-------------|-------------|
| Long-running scheduler loop | Goroutine + `time.Ticker` + `context.Context` cancellation is the canonical pattern |
| Worker pool with N concurrent executors | Goroutines + buffered channels are literally the design |
| Heartbeat + lease timeout detection | `time.AfterFunc`, `sync.Map`, `atomic` — no framework needed |
| Distributed workers over network | `net/http` + WebSocket, or gRPC; both first-class in Go |
| DAG graph algorithms (Kahn's, cycle detection) | `container/list`, `container/heap`, maps — stdlib only |
| Concurrency-safe state machine transitions | `sync.RWMutex` + `sync/atomic` + channels |
| Embedded persistence (SQLite/BoltDB style) | Can use `database/sql` + SQLite, or hand-rolled |

Airflow itself is Python because DAGs are *authored* in Python. Here the DAG is defined declaratively (YAML/JSON), so the authoring-language constraint disappears — and Go's concurrency model is a much better match for the scheduler/executor/worker architecture.

### Frontend: React + React Flow (NOT vanilla D3) ✅

**This is the key stack change from previous projects.** For the first four projects, vanilla TypeScript + D3 was correct because those visualizations were bespoke (space-time diagrams, LSM level trees, B+tree page layouts). Here, the core UI is a **DAG graph with interactive nodes**, which is exactly what React Flow was built for:

- **React Flow (`@xyflow/react`)** — production-grade DAG rendering: pan, zoom, minimap, custom node components, edge routing, selection, drag-to-connect. Building this from scratch in D3 would take weeks and be worse.
- **dagre (`@dagrejs/dagre`)** — automatic hierarchical layout. React Flow has no built-in layouting; dagre is the standard companion. Note the gotcha: dagre returns *center* coordinates, React Flow wants *top-left*, so subtract `width/2` and `height/2`.
- **React** (not vanilla) — the UI has many stateful, interdependent panels (DAG canvas + run history + task detail drawer + logs + worker fleet). React's component model + hooks handle this far better than manual DOM management.
- **TanStack Query** — server-state sync (poll run status, invalidate on WebSocket events). Eliminates hand-rolled cache invalidation.
- **Vite + Bun** — Bun as the runtime/package manager; Vite as the dev server and bundler for the React app.
- **Tailwind CSS** — rapid, consistent styling for the dense operational UI (tables, badges, state chips).

**Where D3 still appears:** the Gantt chart panel (task timeline) uses `d3-scale` + `d3-axis` for time axes inside a React component. React Flow handles the graph; D3 handles the time-series chart.

---

## §2 Concepts Covered

| Area | Concepts |
|------|----------|
| DAG modeling | Directed acyclic graph, cycle detection (Kahn's + DFS back-edge), topological sort, transitive reduction |
| Scheduling | Cron expressions, interval schedules, catchup/backfill, `depends_on_past`, max_active_runs |
| Task state machine | 9 states: none → scheduled → queued → running → success/failed/upstream_failed/skipped/up_for_retry |
| Trigger rules | `all_success`, `all_failed`, `all_done`, `one_success`, `one_failed`, `none_failed`, `none_skipped`, `all_done_min_one_success` |
| Retry logic | Max retries, exponential backoff, jitter, retry_delay, per-task overrides |
| Distributed execution | Worker registration, heartbeat, lease/visibility timeout, task claiming with optimistic locking |
| Failure handling | Worker crash detection (reaper), zombie task cleanup, at-least-once semantics, idempotency keys |
| Concurrency control | Pool slots, per-DAG `max_active_tasks`, per-task `max_active_tis_per_dag`, global parallelism |
| Data passing | XCom-style key-value store scoped to (dag_run, task_id) |
| Branching | Conditional branch operator; skip propagation through downstream tasks |
| Sensors | Poke-mode and reschedule-mode sensors (wait for external condition) |
| SLA & timeouts | Task execution timeout, DAG-level SLA miss detection |
| Dead letter | Tasks exceeding max retries → dead letter queue for inspection/replay |
| Observability | Per-task logs, run duration histograms, Gantt chart, critical path analysis |

---

## §3 Architecture

```
                        Browser (React + React Flow)
                              |
                    REST + WebSocket (localhost:5173 dev / 3001 prod)
                              |
                              v
                     API Server (Go, :8080)
                              |
      +-----------------------+-----------------------+
      |                       |                       |
      v                       v                       v
  DAGRegistry           Scheduler Loop           MetadataStore
  (parse + validate)    (goroutine, 1s tick)     (SQLite / in-mem)
      |                       |                       |
      |                       v                       |
      |               +---------------+               |
      |               | 1. Create DAG |               |
      |               |    runs (cron)|               |
      |               | 2. Evaluate   |<--------------+
      |               |    trigger    |
      |               |    rules      |
      |               | 3. Enqueue    |
      |               |    ready TIs  |
      |               +---------------+
      |                       |
      |                       v
      |                 TaskQueue (priority heap + lease)
      |                       |
      |         +-------------+-------------+
      |         |             |             |
      |         v             v             v
      |    Worker-1       Worker-2      Worker-3    (goroutines OR separate processes)
      |    (heartbeat)    (heartbeat)   (heartbeat)
      |         |             |             |
      |         +-------------+-------------+
      |                       |
      |                       v
      |                 ExecutorReporter --> MetadataStore + EventBus
      |
      v
  Reaper (goroutine): detect expired leases -> requeue zombie tasks

  EventBus --> WebSocket --> Browser (live DAG node color updates)
```

---

## §4 DAG Definition Format

DAGs are declared in YAML (parsed at startup + hot-reloaded on file change).

```yaml
# dags/etl_pipeline.yaml
dag_id: etl_pipeline
description: "Daily ETL: extract, transform, load, notify"
schedule: "0 2 * * *"          # cron: 2am daily
start_date: "2026-01-01T00:00:00Z"
catchup: true                   # backfill missed runs since start_date
max_active_runs: 3              # concurrent DAG runs
max_active_tasks: 8             # concurrent tasks within one run
default_args:
  retries: 3
  retry_delay: "30s"
  retry_backoff: true           # exponential: 30s, 60s, 120s
  retry_backoff_max: "10m"
  execution_timeout: "15m"
  pool: "default"
tags: ["etl", "daily"]

tasks:
  - task_id: extract_users
    operator: http
    config:
      url: "https://api.example.com/users"
      method: GET
    retries: 5                  # overrides default_args

  - task_id: extract_orders
    operator: http
    config:
      url: "https://api.example.com/orders"

  - task_id: wait_for_file
    operator: sensor
    config:
      type: file
      path: "/data/daily_feed.csv"
      poke_interval: "30s"
      timeout: "1h"
      mode: reschedule          # release worker slot between pokes

  - task_id: transform
    operator: shell
    config:
      command: "python transform.py --date {{ ds }}"
    depends_on: [extract_users, extract_orders, wait_for_file]
    trigger_rule: all_success   # default

  - task_id: quality_check
    operator: shell
    config:
      command: "python validate.py"
    depends_on: [transform]

  - task_id: branch_on_quality
    operator: branch
    config:
      # returns a task_id; all other downstream branches are skipped
      condition: "{{ xcom('quality_check', 'pass_rate') }} > 0.95"
      if_true: "load_production"
      if_false: "load_quarantine"
    depends_on: [quality_check]

  - task_id: load_production
    operator: shell
    config: { command: "python load.py --target=prod" }
    depends_on: [branch_on_quality]

  - task_id: load_quarantine
    operator: shell
    config: { command: "python load.py --target=quarantine" }
    depends_on: [branch_on_quality]

  - task_id: notify
    operator: http
    config:
      url: "https://hooks.slack.com/..."
      method: POST
    depends_on: [load_production, load_quarantine]
    trigger_rule: none_failed_min_one_success   # runs if either branch succeeded

  - task_id: cleanup
    operator: shell
    config: { command: "rm -rf /tmp/staging/*" }
    depends_on: [notify]
    trigger_rule: all_done      # always runs, even if upstream failed
```

### Go representation

```go
// internal/dag/model.go
type DAG struct {
    DagID          string            `yaml:"dag_id"`
    Description    string            `yaml:"description"`
    Schedule       string            `yaml:"schedule"`         // cron or "@daily", "@hourly", "" (manual only)
    StartDate      time.Time         `yaml:"start_date"`
    EndDate        *time.Time        `yaml:"end_date"`
    Catchup        bool              `yaml:"catchup"`
    MaxActiveRuns  int               `yaml:"max_active_runs"`
    MaxActiveTasks int               `yaml:"max_active_tasks"`
    DefaultArgs    TaskArgs          `yaml:"default_args"`
    Tags           []string          `yaml:"tags"`
    Tasks          []TaskDef         `yaml:"tasks"`

    // Derived (computed at parse time)
    taskMap        map[string]*TaskDef
    upstream       map[string][]string  // taskID -> upstream taskIDs
    downstream     map[string][]string  // taskID -> downstream taskIDs
    topoOrder      []string             // Kahn's algorithm result
}

type TaskDef struct {
    TaskID           string            `yaml:"task_id"`
    Operator         OperatorType      `yaml:"operator"`
    Config           map[string]any    `yaml:"config"`
    DependsOn        []string          `yaml:"depends_on"`
    TriggerRule      TriggerRule       `yaml:"trigger_rule"`
    Retries          *int              `yaml:"retries"`
    RetryDelay       *time.Duration    `yaml:"retry_delay"`
    RetryBackoff     *bool             `yaml:"retry_backoff"`
    RetryBackoffMax  *time.Duration    `yaml:"retry_backoff_max"`
    ExecutionTimeout *time.Duration    `yaml:"execution_timeout"`
    Pool             string            `yaml:"pool"`
    Priority         int               `yaml:"priority"`         // higher = scheduled first
    DependsOnPast    bool              `yaml:"depends_on_past"`
}

type OperatorType string
const (
    OpShell  OperatorType = "shell"
    OpHTTP   OperatorType = "http"
    OpPython OperatorType = "python"
    OpSensor OperatorType = "sensor"
    OpBranch OperatorType = "branch"
    OpNoop   OperatorType = "noop"     // dummy/join node
)
```

---

## §5 DAG Validation (Cycle Detection + Topological Sort)

```go
// internal/dag/graph.go

var ErrCycleDetected = errors.New("dag contains a cycle")

// BuildGraph: construct adjacency maps and validate acyclicity via Kahn's algorithm.
// Kahn is preferred over DFS here because it naturally produces the "ready set"
// (in-degree zero nodes) which the scheduler reuses at runtime.
func (d *DAG) BuildGraph() error {
    d.taskMap    = make(map[string]*TaskDef, len(d.Tasks))
    d.upstream   = make(map[string][]string)
    d.downstream = make(map[string][]string)

    for i := range d.Tasks {
        t := &d.Tasks[i]
        if _, dup := d.taskMap[t.TaskID]; dup {
            return fmt.Errorf("duplicate task_id %q", t.TaskID)
        }
        d.taskMap[t.TaskID] = t
    }

    // Build edges; validate all depends_on references exist
    for _, t := range d.Tasks {
        for _, up := range t.DependsOn {
            if _, ok := d.taskMap[up]; !ok {
                return fmt.Errorf("task %q depends on unknown task %q", t.TaskID, up)
            }
            d.upstream[t.TaskID]  = append(d.upstream[t.TaskID], up)
            d.downstream[up]      = append(d.downstream[up], t.TaskID)
        }
    }

    // Kahn's algorithm: topological sort + cycle detection
    inDegree := make(map[string]int, len(d.Tasks))
    for _, t := range d.Tasks {
        inDegree[t.TaskID] = len(d.upstream[t.TaskID])
    }

    // Deterministic tie-break: sort the ready queue so topo order is reproducible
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

        var newlyReady []string
        for _, down := range d.downstream[n] {
            inDegree[down]--
            if inDegree[down] == 0 { newlyReady = append(newlyReady, down) }
        }
        sort.Strings(newlyReady)
        ready = append(ready, newlyReady...)
        sort.Strings(ready)
    }

    if len(order) != len(d.Tasks) {
        // Find the actual cycle for a useful error message (DFS back-edge)
        cycle := d.findCycle()
        return fmt.Errorf("%w: %v", ErrCycleDetected, cycle)
    }

    d.topoOrder = order
    return nil
}

// findCycle: DFS with three-color marking to report the exact cycle path
func (d *DAG) findCycle() []string {
    const (white, gray, black = 0, 1, 2)
    color := make(map[string]int)
    var stack, cycle []string

    var dfs func(string) bool
    dfs = func(n string) bool {
        color[n] = gray
        stack = append(stack, n)
        for _, down := range d.downstream[n] {
            if color[down] == gray {
                // Back edge found: extract cycle from stack
                for i, s := range stack {
                    if s == down { cycle = append([]string{}, stack[i:]...); break }
                }
                cycle = append(cycle, down)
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
```

---

## §6 Task Instance State Machine

```
                        ┌─────────────────────────────────────────┐
                        │                                          │
   [NONE] ──scheduler──> [SCHEDULED] ──enqueue──> [QUEUED] ──claim──> [RUNNING]
                              │                       │                   │
                              │                       │           ┌───────┼───────┬──────────┐
                              │                       │           v       v       v          v
                              │                       │      [SUCCESS] [FAILED] [SKIPPED] [UP_FOR_RETRY]
                              │                       │                   │                  │
                              │                       │                   │                  │
                              │                  lease expired            │            retry_delay elapsed
                              │                  (zombie reaper)          │                  │
                              │                       │                   v                  │
                              │                       └──────────> [UP_FOR_RETRY] ───────────┘
                              │                                           │
                              │                                    retries exhausted
                              │                                           v
                              │                                      [FAILED]
                              │                                           │
                              │                              downstream propagation
                              │                                           v
                              └───────────────────────────────> [UPSTREAM_FAILED]

  Also: [RUNNING] --timeout--> [FAILED]
        [SCHEDULED] --trigger_rule=skip--> [SKIPPED]
        Sensor mode=reschedule: [RUNNING] --poke miss--> [UP_FOR_RESCHEDULE] --> [SCHEDULED]
```

```go
// internal/state/state.go
type TaskState string
const (
    StateNone            TaskState = "none"             // not yet considered
    StateScheduled       TaskState = "scheduled"        // deps met, awaiting queue slot
    StateQueued          TaskState = "queued"           // in task queue, awaiting worker
    StateRunning         TaskState = "running"          // claimed by worker, executing
    StateSuccess         TaskState = "success"
    StateFailed          TaskState = "failed"
    StateUpstreamFailed  TaskState = "upstream_failed"  // trigger rule not satisfiable
    StateSkipped         TaskState = "skipped"          // branch not taken, or skip propagation
    StateUpForRetry      TaskState = "up_for_retry"     // failed but retries remain
    StateUpForReschedule TaskState = "up_for_reschedule" // sensor in reschedule mode
    StateDeferred        TaskState = "deferred"          // waiting on external trigger
)

func (s TaskState) IsTerminal() bool {
    switch s {
    case StateSuccess, StateFailed, StateUpstreamFailed, StateSkipped:
        return true
    }
    return false
}

func (s TaskState) IsDone() bool { return s.IsTerminal() }
func (s TaskState) IsRunnable() bool { return s == StateScheduled || s == StateUpForRetry }
```

### Valid transitions table

```go
var validTransitions = map[TaskState][]TaskState{
    StateNone:            {StateScheduled, StateSkipped, StateUpstreamFailed},
    StateScheduled:       {StateQueued, StateSkipped, StateUpstreamFailed},
    StateQueued:          {StateRunning, StateUpForRetry, StateFailed}, // lease expiry -> retry
    StateRunning:         {StateSuccess, StateFailed, StateUpForRetry, StateUpForReschedule, StateDeferred},
    StateUpForRetry:      {StateScheduled, StateFailed},
    StateUpForReschedule: {StateScheduled},
    StateDeferred:        {StateScheduled, StateFailed},
    // terminal states have no outgoing transitions
    StateSuccess:         {},
    StateFailed:          {},
    StateUpstreamFailed:  {},
    StateSkipped:         {},
}

func CanTransition(from, to TaskState) bool {
    for _, allowed := range validTransitions[from] { if allowed == to { return true } }
    return false
}
```

---

## §7 Trigger Rules (dependency evaluation)

The single most subtle piece of Airflow semantics. Evaluated on every scheduler tick for every non-terminal task instance.

```go
// internal/scheduler/triggerrule.go
type TriggerRule string
const (
    TriggerAllSuccess           TriggerRule = "all_success"              // default
    TriggerAllFailed            TriggerRule = "all_failed"
    TriggerAllDone              TriggerRule = "all_done"
    TriggerAllDoneMinOneSuccess TriggerRule = "all_done_min_one_success"
    TriggerOneSuccess           TriggerRule = "one_success"
    TriggerOneFailed            TriggerRule = "one_failed"
    TriggerOneDone              TriggerRule = "one_done"
    TriggerNoneFailed           TriggerRule = "none_failed"
    TriggerNoneFailedMinOneSuccess TriggerRule = "none_failed_min_one_success"
    TriggerNoneSkipped          TriggerRule = "none_skipped"
    TriggerAlways               TriggerRule = "always"                   // no dependencies at all
)

// UpstreamCounts: tallied once per evaluation
type UpstreamCounts struct {
    Total          int
    Success        int
    Failed         int
    UpstreamFailed int
    Skipped        int
    Done           int  // success + failed + upstream_failed + skipped
}

// TriggerDecision: what the scheduler should do with this task instance
type TriggerDecision int
const (
    DecisionWait           TriggerDecision = iota // dependencies not yet resolved
    DecisionRun                                   // dependencies satisfied -> SCHEDULED
    DecisionSkip                                  // -> SKIPPED
    DecisionUpstreamFailed                        // -> UPSTREAM_FAILED
)

func EvaluateTriggerRule(rule TriggerRule, c UpstreamCounts) TriggerDecision {
    switch rule {

    case TriggerAllSuccess:
        if c.Success == c.Total { return DecisionRun }
        // Any failure makes all_success unsatisfiable
        if c.Failed > 0 || c.UpstreamFailed > 0 { return DecisionUpstreamFailed }
        // Skips cascade through all_success
        if c.Skipped > 0 { return DecisionSkip }
        return DecisionWait

    case TriggerAllFailed:
        if c.Failed+c.UpstreamFailed == c.Total { return DecisionRun }
        if c.Success > 0 { return DecisionSkip }  // can never be all_failed now
        if c.Done == c.Total { return DecisionSkip }
        return DecisionWait

    case TriggerAllDone:
        if c.Done == c.Total { return DecisionRun }
        return DecisionWait

    case TriggerAllDoneMinOneSuccess:
        if c.Done == c.Total {
            if c.Success >= 1 { return DecisionRun }
            return DecisionSkip
        }
        return DecisionWait

    case TriggerOneSuccess:
        if c.Success >= 1 { return DecisionRun }
        if c.Done == c.Total { return DecisionSkip }  // all done, none succeeded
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
        if c.Done == c.Total { return DecisionRun }  // all success or skipped
        return DecisionWait

    case TriggerNoneFailedMinOneSuccess:
        if c.Failed > 0 || c.UpstreamFailed > 0 { return DecisionUpstreamFailed }
        if c.Done == c.Total {
            if c.Success >= 1 { return DecisionRun }
            return DecisionSkip
        }
        return DecisionWait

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

**Airflow-matching edge case (documented explicitly):** with `all_success`, if one upstream is `skipped` and another is `failed`, whichever the scheduler observes first determines the outcome. If both are observed in the same evaluation, `upstream_failed` wins (checked before `skipped` in the code above).

---

## §8 Scheduler Loop

The heart of the system. Runs as a single goroutine on a ticker.

```go
// internal/scheduler/scheduler.go
type Scheduler struct {
    registry  *dag.Registry
    store     store.MetadataStore
    queue     *TaskQueue
    pools     *PoolManager
    bus       *events.Bus
    cfg       Config
}

func (s *Scheduler) Run(ctx context.Context) error {
    ticker := time.NewTicker(s.cfg.SchedulerInterval) // default 1s
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            return ctx.Err()
        case <-ticker.C:
            if err := s.tick(ctx); err != nil {
                s.bus.Publish(events.Event{Type: events.EvtSchedulerError, Extra: map[string]any{"err": err.Error()}})
            }
        }
    }
}

func (s *Scheduler) tick(ctx context.Context) error {
    start := time.Now()

    // Step 1: create new DAG runs from schedules (cron/interval + catchup)
    if err := s.createDagRuns(ctx); err != nil { return err }

    // Step 2: for each active DAG run, evaluate task dependencies
    runs, err := s.store.ListActiveDagRuns(ctx)
    if err != nil { return err }
    for _, run := range runs {
        if err := s.scheduleDagRun(ctx, run); err != nil { return err }
    }

    // Step 3: fill executor slots from the SCHEDULED pool, respecting concurrency limits
    if err := s.enqueueReadyTasks(ctx); err != nil { return err }

    // Step 4: process retries whose backoff has elapsed
    if err := s.processRetries(ctx); err != nil { return err }

    // Step 5: finalize DAG runs whose tasks are all terminal
    if err := s.finalizeDagRuns(ctx, runs); err != nil { return err }

    s.bus.Publish(events.Event{Type: events.EvtSchedulerTick, Extra: map[string]any{
        "duration_ms": time.Since(start).Milliseconds(),
        "active_runs": len(runs),
    }})
    return nil
}
```

### 8.1 Creating DAG runs (cron + catchup)

```go
func (s *Scheduler) createDagRuns(ctx context.Context) error {
    for _, d := range s.registry.All() {
        if d.Schedule == "" { continue } // manual-trigger-only DAG

        activeCount, _ := s.store.CountActiveDagRuns(ctx, d.DagID)
        if activeCount >= d.MaxActiveRuns { continue }

        lastRun, _ := s.store.LatestDagRun(ctx, d.DagID)
        var nextLogical time.Time
        if lastRun == nil {
            nextLogical = d.StartDate
        } else {
            nextLogical = d.NextSchedule(lastRun.LogicalDate)
        }

        now := time.Now().UTC()
        for nextLogical.Before(now) && activeCount < d.MaxActiveRuns {
            // Airflow semantics: a run for interval [logical, logical+interval)
            // is triggered AFTER the interval ends
            intervalEnd := d.NextSchedule(nextLogical)
            if intervalEnd.After(now) { break }

            run := &store.DagRun{
                RunID:       fmt.Sprintf("scheduled__%s", nextLogical.Format(time.RFC3339)),
                DagID:       d.DagID,
                LogicalDate: nextLogical,
                State:       store.RunRunning,
                RunType:     store.RunTypeScheduled,
                StartedAt:   now,
            }
            if err := s.store.CreateDagRun(ctx, run); err != nil { return err }
            if err := s.store.CreateTaskInstances(ctx, run, d); err != nil { return err }

            s.bus.Publish(events.Event{Type: events.EvtDagRunCreated, Extra: map[string]any{
                "dag_id": d.DagID, "run_id": run.RunID, "logical_date": nextLogical,
            }})

            activeCount++
            if !d.Catchup {
                // Skip forward to the most recent interval only
                nextLogical = d.MostRecentSchedule(now)
                break
            }
            nextLogical = intervalEnd
        }
    }
    return nil
}
```

### 8.2 Evaluating dependencies for one DAG run

```go
func (s *Scheduler) scheduleDagRun(ctx context.Context, run *store.DagRun) error {
    d, ok := s.registry.Get(run.DagID)
    if !ok { return fmt.Errorf("dag %s not in registry", run.DagID) }

    tis, err := s.store.ListTaskInstances(ctx, run.DagID, run.RunID)
    if err != nil { return err }

    stateByTask := make(map[string]TaskState, len(tis))
    for _, ti := range tis { stateByTask[ti.TaskID] = ti.State }

    // Walk in topological order so upstream decisions propagate within a single tick
    for _, taskID := range d.TopoOrder() {
        ti := findTI(tis, taskID)
        if ti == nil || ti.State.IsTerminal() { continue }
        if ti.State != StateNone { continue } // already scheduled/queued/running

        task := d.Task(taskID)
        upstreamIDs := d.Upstream(taskID)

        // Root task: no dependencies
        if len(upstreamIDs) == 0 {
            s.transition(ctx, ti, StateScheduled, "root task, no dependencies")
            stateByTask[taskID] = StateScheduled
            continue
        }

        counts := tallyUpstream(upstreamIDs, stateByTask)
        decision := EvaluateTriggerRule(task.TriggerRule, counts)

        // depends_on_past: previous run's same task must have succeeded
        if decision == DecisionRun && task.DependsOnPast {
            prevOK, err := s.store.PreviousRunTaskSucceeded(ctx, run.DagID, taskID, run.LogicalDate)
            if err != nil { return err }
            if !prevOK { continue } // stay in NONE, retry next tick
        }

        switch decision {
        case DecisionRun:
            s.transition(ctx, ti, StateScheduled, fmt.Sprintf("trigger_rule %s satisfied", task.TriggerRule))
            stateByTask[taskID] = StateScheduled
        case DecisionSkip:
            s.transition(ctx, ti, StateSkipped, "upstream skipped / rule unsatisfiable")
            stateByTask[taskID] = StateSkipped
        case DecisionUpstreamFailed:
            s.transition(ctx, ti, StateUpstreamFailed, "upstream failure, rule unsatisfiable")
            stateByTask[taskID] = StateUpstreamFailed
        case DecisionWait:
            // no-op; re-evaluated next tick
        }
    }
    return nil
}

func tallyUpstream(ids []string, states map[string]TaskState) UpstreamCounts {
    c := UpstreamCounts{Total: len(ids)}
    for _, id := range ids {
        switch states[id] {
        case StateSuccess:        c.Success++;        c.Done++
        case StateFailed:         c.Failed++;         c.Done++
        case StateUpstreamFailed: c.UpstreamFailed++; c.Done++
        case StateSkipped:        c.Skipped++;        c.Done++
        }
    }
    return c
}
```

### 8.3 Critical section: enqueueing with concurrency limits

```go
// This mirrors Airflow's "_critical_section_execute_task_instances".
// Bounded by: global parallelism, per-DAG max_active_tasks, per-pool slots.
func (s *Scheduler) enqueueReadyTasks(ctx context.Context) error {
    s.pools.Lock()          // row-level lock equivalent
    defer s.pools.Unlock()

    globalSlots := s.cfg.Parallelism - s.store.CountRunningOrQueued(ctx)
    if globalSlots <= 0 { return nil }

    candidates, err := s.store.ListScheduledTaskInstances(ctx, s.cfg.MaxTisPerQuery)
    if err != nil { return err }

    // Priority order: task priority DESC, then logical_date ASC (oldest first)
    sort.Slice(candidates, func(i, j int) bool {
        if candidates[i].Priority != candidates[j].Priority {
            return candidates[i].Priority > candidates[j].Priority
        }
        return candidates[i].LogicalDate.Before(candidates[j].LogicalDate)
    })

    dagActive := make(map[string]int)
    enqueued := 0

    for _, ti := range candidates {
        if enqueued >= globalSlots { break }

        d, _ := s.registry.Get(ti.DagID)

        // Per-DAG concurrency
        if dagActive[ti.DagID] == 0 {
            dagActive[ti.DagID], _ = s.store.CountRunningTasksInDag(ctx, ti.DagID)
        }
        if dagActive[ti.DagID] >= d.MaxActiveTasks { continue }

        // Pool slots
        if !s.pools.TryAcquire(ti.Pool) { continue }

        // Transition + enqueue
        s.transition(ctx, ti, StateQueued, "slot acquired")
        s.queue.Push(&QueuedTask{
            TIKey:    ti.Key(),
            Priority: ti.Priority,
            EnqueuedAt: time.Now(),
        })

        dagActive[ti.DagID]++
        enqueued++
    }
    return nil
}
```

---

## §9 Task Queue with Leases

```go
// internal/queue/queue.go

type QueuedTask struct {
    TIKey      TaskInstanceKey  // {DagID, RunID, TaskID, TryNumber}
    Priority   int
    EnqueuedAt time.Time

    // Lease fields (set on claim)
    ClaimedBy  string     // worker ID
    ClaimedAt  time.Time
    LeaseUntil time.Time
}

type TaskQueue struct {
    mu       sync.Mutex
    pending  *priorityHeap                 // not yet claimed
    inFlight map[TaskInstanceKey]*QueuedTask // claimed, lease active
    bus      *events.Bus
}

// Claim: atomically pop highest-priority pending task and set a lease.
// This is the at-least-once delivery primitive.
func (q *TaskQueue) Claim(workerID string, leaseDuration time.Duration) (*QueuedTask, bool) {
    q.mu.Lock()
    defer q.mu.Unlock()
    if q.pending.Len() == 0 { return nil, false }

    t := heap.Pop(q.pending).(*QueuedTask)
    t.ClaimedBy  = workerID
    t.ClaimedAt  = time.Now()
    t.LeaseUntil = t.ClaimedAt.Add(leaseDuration)
    q.inFlight[t.TIKey] = t

    q.bus.Publish(events.Event{Type: events.EvtTaskClaimed, Extra: map[string]any{
        "task": t.TIKey.String(), "worker": workerID,
        "lease_until": t.LeaseUntil,
    }})
    return t, true
}

// ExtendLease: called by worker heartbeat for long-running tasks
func (q *TaskQueue) ExtendLease(key TaskInstanceKey, workerID string, d time.Duration) error {
    q.mu.Lock()
    defer q.mu.Unlock()
    t, ok := q.inFlight[key]
    if !ok { return ErrNotInFlight }
    if t.ClaimedBy != workerID { return ErrNotLeaseOwner }
    t.LeaseUntil = time.Now().Add(d)
    return nil
}

// Ack: worker reports terminal state; remove from in-flight
func (q *TaskQueue) Ack(key TaskInstanceKey, workerID string) error {
    q.mu.Lock()
    defer q.mu.Unlock()
    t, ok := q.inFlight[key]
    if !ok { return ErrNotInFlight }
    if t.ClaimedBy != workerID { return ErrNotLeaseOwner }
    delete(q.inFlight, key)
    return nil
}

// ExpiredLeases: called by the Reaper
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

---

## §10 Worker Pool & Distributed Execution

Two execution modes, switchable via config:

### 10.1 LocalExecutor (goroutine pool, in-process)

```go
// internal/executor/local.go
type LocalExecutor struct {
    queue      *queue.TaskQueue
    store      store.MetadataStore
    registry   *dag.Registry
    ops        map[OperatorType]Operator
    numWorkers int
    bus        *events.Bus
}

func (e *LocalExecutor) Run(ctx context.Context) error {
    g, ctx := errgroup.WithContext(ctx)
    for i := 0; i < e.numWorkers; i++ {
        workerID := fmt.Sprintf("local-worker-%d", i)
        g.Go(func() error { return e.workerLoop(ctx, workerID) })
    }
    return g.Wait()
}

func (e *LocalExecutor) workerLoop(ctx context.Context, workerID string) error {
    poll := time.NewTicker(200 * time.Millisecond)
    defer poll.Stop()
    for {
        select {
        case <-ctx.Done(): return nil
        case <-poll.C:
            t, ok := e.queue.Claim(workerID, e.cfg.LeaseDuration)
            if !ok { continue }
            e.execute(ctx, workerID, t)
        }
    }
}
```

### 10.2 RemoteExecutor (HTTP/WebSocket workers, separate processes)

```go
// internal/executor/remote.go
// Workers are separate OS processes (or containers) that:
//   1. POST /api/v1/workers/register  {worker_id, capacity, tags}
//   2. Loop: POST /api/v1/tasks/claim {worker_id} -> task payload or 204
//   3. During execution: POST /api/v1/tasks/:key/heartbeat every heartbeat_interval
//   4. On completion: POST /api/v1/tasks/:key/complete {state, output, xcom, logs}

type WorkerRegistration struct {
    WorkerID     string    `json:"worker_id"`
    Hostname     string    `json:"hostname"`
    Capacity     int       `json:"capacity"`      // max concurrent tasks
    Tags         []string  `json:"tags"`          // for task routing (queue affinity)
    RegisteredAt time.Time `json:"registered_at"`
    LastHeartbeat time.Time `json:"last_heartbeat"`
    ActiveTasks  int       `json:"active_tasks"`
    State        WorkerState `json:"state"`
}

type WorkerState string
const (
    WorkerOnline   WorkerState = "online"
    WorkerBusy     WorkerState = "busy"      // at capacity
    WorkerDraining WorkerState = "draining"  // no new tasks, finish current
    WorkerOffline  WorkerState = "offline"   // heartbeat missed
)

type WorkerRegistry struct {
    mu      sync.RWMutex
    workers map[string]*WorkerRegistration
    bus     *events.Bus
}

// DetectDeadWorkers: called by Reaper on every tick
func (wr *WorkerRegistry) DetectDeadWorkers(timeout time.Duration) []string {
    wr.mu.Lock()
    defer wr.mu.Unlock()
    var dead []string
    cutoff := time.Now().Add(-timeout)
    for id, w := range wr.workers {
        if w.State != WorkerOffline && w.LastHeartbeat.Before(cutoff) {
            w.State = WorkerOffline
            dead = append(dead, id)
            wr.bus.Publish(events.Event{Type: events.EvtWorkerOffline, Extra: map[string]any{
                "worker_id": id, "last_heartbeat": w.LastHeartbeat,
            }})
        }
    }
    return dead
}
```

---

## §11 Reaper (Zombie Task Detection)

```go
// internal/scheduler/reaper.go
// The Reaper is what makes at-least-once semantics work.
// It detects tasks whose worker died mid-execution and requeues them.

type Reaper struct {
    queue   *queue.TaskQueue
    workers *WorkerRegistry
    store   store.MetadataStore
    bus     *events.Bus
    cfg     Config
}

func (r *Reaper) Run(ctx context.Context) error {
    ticker := time.NewTicker(r.cfg.ReaperInterval) // default 5s
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done(): return nil
        case <-ticker.C:
            r.reap(ctx)
        }
    }
}

func (r *Reaper) reap(ctx context.Context) {
    // 1. Mark workers offline if heartbeat missed
    dead := r.workers.DetectDeadWorkers(r.cfg.WorkerHeartbeatTimeout)

    // 2. Find tasks whose lease expired (covers both dead workers AND stuck tasks)
    expired := r.queue.ExpiredLeases(time.Now())

    for _, t := range expired {
        ti, err := r.store.GetTaskInstance(ctx, t.TIKey)
        if err != nil { continue }

        r.bus.Publish(events.Event{Type: events.EvtZombieDetected, Extra: map[string]any{
            "task": t.TIKey.String(), "worker": t.ClaimedBy,
            "lease_expired_at": t.LeaseUntil,
        }})

        // Requeue as a retry (increments try_number)
        if ti.TryNumber < ti.MaxRetries {
            r.store.TransitionTask(ctx, t.TIKey, StateUpForRetry,
                fmt.Sprintf("zombie: lease expired (worker %s)", t.ClaimedBy))
        } else {
            r.store.TransitionTask(ctx, t.TIKey, StateFailed, "zombie: retries exhausted")
            r.store.PushToDeadLetter(ctx, t.TIKey, "lease expired, retries exhausted")
        }
    }

    // 3. Tasks stuck in QUEUED for too long (worker never claimed them)
    stuck, _ := r.store.ListStuckQueuedTasks(ctx, r.cfg.QueuedTaskTimeout)
    for _, ti := range stuck {
        r.store.TransitionTask(ctx, ti.Key(), StateUpForRetry, "stuck in queued")
    }

    // 4. Tasks exceeding execution_timeout
    timedOut, _ := r.store.ListTimedOutRunningTasks(ctx)
    for _, ti := range timedOut {
        r.store.TransitionTask(ctx, ti.Key(), StateUpForRetry, "execution timeout exceeded")
    }

    _ = dead
}
```

---

## §12 Retry Logic with Exponential Backoff + Jitter

```go
// internal/scheduler/retry.go

// NextRetryDelay: exponential backoff with full jitter (AWS-recommended)
// attempt is 1-indexed (first retry = attempt 1)
func NextRetryDelay(base time.Duration, attempt int, backoff bool, max time.Duration) time.Duration {
    if !backoff { return base }

    // Exponential: base * 2^(attempt-1)
    exp := float64(base) * math.Pow(2, float64(attempt-1))
    if max > 0 && time.Duration(exp) > max { exp = float64(max) }

    // Full jitter: random in [0, exp) prevents thundering herd
    // (all failed tasks retrying at exactly the same moment)
    jittered := rand.Float64() * exp

    // Floor at 10% of computed delay so we never retry instantly
    floor := exp * 0.1
    if jittered < floor { jittered = floor }

    return time.Duration(jittered)
}

func (s *Scheduler) processRetries(ctx context.Context) error {
    retryable, err := s.store.ListTasksReadyForRetry(ctx, time.Now())
    if err != nil { return err }
    for _, ti := range retryable {
        s.transition(ctx, ti, StateScheduled,
            fmt.Sprintf("retry attempt %d/%d", ti.TryNumber+1, ti.MaxRetries))
        s.bus.Publish(events.Event{Type: events.EvtTaskRetry, Extra: map[string]any{
            "task": ti.Key().String(), "attempt": ti.TryNumber + 1,
        }})
    }
    return nil
}

// On task failure, the executor computes the next retry time:
func (e *Executor) handleFailure(ctx context.Context, ti *TaskInstance, execErr error) {
    ti.TryNumber++
    if ti.TryNumber > ti.MaxRetries {
        e.store.TransitionTask(ctx, ti.Key(), StateFailed, execErr.Error())
        e.store.PushToDeadLetter(ctx, ti.Key(), execErr.Error())
        return
    }
    delay := NextRetryDelay(ti.RetryDelay, ti.TryNumber, ti.RetryBackoff, ti.RetryBackoffMax)
    ti.NextRetryAt = time.Now().Add(delay)
    e.store.TransitionTask(ctx, ti.Key(), StateUpForRetry, execErr.Error())
}
```

---

## §13 Operators

```go
// internal/operator/operator.go
type Operator interface {
    Execute(ctx context.Context, req ExecRequest) (ExecResult, error)
    Type() OperatorType
}

type ExecRequest struct {
    TIKey     TaskInstanceKey
    Config    map[string]any
    XCom      XComReader        // read upstream task outputs
    Logger    io.Writer         // streamed back to UI
    Templates TemplateContext   // {{ ds }}, {{ run_id }}, {{ dag_id }}, etc.
}

type ExecResult struct {
    State      TaskState
    XComPush   map[string]any  // values published for downstream tasks
    BranchTake string          // for branch operator: which task_id to follow
    Reschedule *time.Duration  // for sensors in reschedule mode
}
```

| Operator | Behavior |
|----------|----------|
| `shell` | Run a shell command; stream stdout/stderr to logs; exit code 0 = success. Supports templating. |
| `http` | HTTP request; configurable method/headers/body; success on 2xx; response body pushed to XCom |
| `python` | Execute a Python snippet via subprocess (`python -c` or script file); JSON stdout parsed to XCom |
| `sensor` | Poll a condition (`file` exists, `http` returns 200, `xcom` key present). Two modes: `poke` (holds worker slot), `reschedule` (releases slot between checks) |
| `branch` | Evaluate a condition; return one task_id to follow; all other downstream branches → SKIPPED |
| `noop` | Immediate success. Used as join/fan-in nodes and DAG structure anchors. |

### Sensor reschedule mode (important detail)

```go
// A reschedule-mode sensor does NOT hold a worker slot between pokes.
// It returns Reschedule: &interval; the scheduler transitions it back to SCHEDULED
// with a next_poke_at timestamp. This is how Airflow avoids worker starvation
// on long-running sensors.
func (s *SensorOperator) Execute(ctx context.Context, req ExecRequest) (ExecResult, error) {
    ok, err := s.poke(ctx, req.Config)
    if err != nil { return ExecResult{State: StateFailed}, err }
    if ok { return ExecResult{State: StateSuccess}, nil }

    mode := req.Config["mode"].(string)
    if mode == "reschedule" {
        interval := parseDuration(req.Config["poke_interval"])
        return ExecResult{State: StateUpForReschedule, Reschedule: &interval}, nil
    }
    // poke mode: sleep in-place, holding the worker slot
    time.Sleep(parseDuration(req.Config["poke_interval"]))
    return s.Execute(ctx, req) // recurse until timeout ctx fires
}
```

---

## §14 XCom (Cross-Task Communication)

```go
// internal/xcom/xcom.go
// Key-value store scoped to (dag_id, run_id, task_id, key).
// Downstream tasks read upstream outputs. Deliberately size-limited
// to discourage passing large data (that's what object storage is for).

const MaxXComValueBytes = 48 * 1024 // 48KB, like Airflow's default

type XComEntry struct {
    DagID     string    `json:"dag_id"`
    RunID     string    `json:"run_id"`
    TaskID    string    `json:"task_id"`
    Key       string    `json:"key"`
    Value     []byte    `json:"value"`     // JSON-encoded
    Timestamp time.Time `json:"timestamp"`
}

type XComStore interface {
    Push(ctx context.Context, e XComEntry) error
    Pull(ctx context.Context, dagID, runID, taskID, key string) ([]byte, error)
    PullAll(ctx context.Context, dagID, runID, taskID string) (map[string][]byte, error)
    Clear(ctx context.Context, dagID, runID string) error
}

// Template access: {{ xcom('upstream_task', 'result_key') }}
```

---

## §15 Metadata Store

```go
// internal/store/store.go
// Interface allows in-memory (tests, demo) and SQLite (persistent) implementations.

type MetadataStore interface {
    // DAG runs
    CreateDagRun(ctx context.Context, run *DagRun) error
    GetDagRun(ctx context.Context, dagID, runID string) (*DagRun, error)
    ListActiveDagRuns(ctx context.Context) ([]*DagRun, error)
    ListDagRuns(ctx context.Context, dagID string, limit int) ([]*DagRun, error)
    CountActiveDagRuns(ctx context.Context, dagID string) (int, error)
    LatestDagRun(ctx context.Context, dagID string) (*DagRun, error)
    UpdateDagRunState(ctx context.Context, dagID, runID string, state RunState) error

    // Task instances
    CreateTaskInstances(ctx context.Context, run *DagRun, d *dag.DAG) error
    GetTaskInstance(ctx context.Context, key TaskInstanceKey) (*TaskInstance, error)
    ListTaskInstances(ctx context.Context, dagID, runID string) ([]*TaskInstance, error)
    ListScheduledTaskInstances(ctx context.Context, limit int) ([]*TaskInstance, error)
    ListTasksReadyForRetry(ctx context.Context, now time.Time) ([]*TaskInstance, error)
    ListStuckQueuedTasks(ctx context.Context, timeout time.Duration) ([]*TaskInstance, error)
    ListTimedOutRunningTasks(ctx context.Context) ([]*TaskInstance, error)
    TransitionTask(ctx context.Context, key TaskInstanceKey, to TaskState, reason string) error
    CountRunningOrQueued(ctx context.Context) int
    CountRunningTasksInDag(ctx context.Context, dagID string) (int, error)
    PreviousRunTaskSucceeded(ctx context.Context, dagID, taskID string, before time.Time) (bool, error)

    // Logs
    AppendLog(ctx context.Context, key TaskInstanceKey, line string) error
    GetLogs(ctx context.Context, key TaskInstanceKey) ([]string, error)

    // Dead letter
    PushToDeadLetter(ctx context.Context, key TaskInstanceKey, reason string) error
    ListDeadLetter(ctx context.Context) ([]*DeadLetterEntry, error)
    ReplayDeadLetter(ctx context.Context, key TaskInstanceKey) error
}

type TaskInstanceKey struct {
    DagID     string
    RunID     string
    TaskID    string
    TryNumber int
}

type TaskInstance struct {
    TaskInstanceKey
    State           TaskState
    Operator        OperatorType
    Pool            string
    Priority        int
    MaxRetries      int
    RetryDelay      time.Duration
    RetryBackoff    bool
    RetryBackoffMax time.Duration
    ExecutionTimeout time.Duration
    LogicalDate     time.Time
    QueuedAt        *time.Time
    StartedAt       *time.Time
    EndedAt         *time.Time
    NextRetryAt     *time.Time
    WorkerID        string
    Reason          string      // last state transition reason
    Duration        time.Duration
}
```

---

## §16 Event System (→ WebSocket)

```go
type EventType string
const (
    // Scheduler
    EvtSchedulerTick      EventType = "scheduler_tick"
    EvtSchedulerError     EventType = "scheduler_error"
    // DAG runs
    EvtDagRunCreated      EventType = "dag_run_created"
    EvtDagRunSuccess      EventType = "dag_run_success"
    EvtDagRunFailed       EventType = "dag_run_failed"
    EvtDagParsed          EventType = "dag_parsed"
    EvtDagParseError      EventType = "dag_parse_error"
    // Task lifecycle
    EvtTaskScheduled      EventType = "task_scheduled"
    EvtTaskQueued         EventType = "task_queued"
    EvtTaskClaimed        EventType = "task_claimed"
    EvtTaskStarted        EventType = "task_started"
    EvtTaskSuccess        EventType = "task_success"
    EvtTaskFailed         EventType = "task_failed"
    EvtTaskSkipped        EventType = "task_skipped"
    EvtTaskUpstreamFailed EventType = "task_upstream_failed"
    EvtTaskRetry          EventType = "task_retry"
    EvtTaskTimeout        EventType = "task_timeout"
    EvtTaskLog            EventType = "task_log"          // streamed log line
    // Trigger rule decisions (for the visualizer)
    EvtTriggerEvaluated   EventType = "trigger_evaluated"
    // Workers
    EvtWorkerRegistered   EventType = "worker_registered"
    EvtWorkerHeartbeat    EventType = "worker_heartbeat"
    EvtWorkerOffline      EventType = "worker_offline"
    EvtWorkerDraining     EventType = "worker_draining"
    // Reaper
    EvtZombieDetected     EventType = "zombie_detected"
    EvtLeaseExpired       EventType = "lease_expired"
    EvtDeadLetterPush     EventType = "dead_letter_push"
    // Pools
    EvtPoolSlotAcquired   EventType = "pool_slot_acquired"
    EvtPoolSlotReleased   EventType = "pool_slot_released"
    EvtPoolExhausted      EventType = "pool_exhausted"
    // XCom
    EvtXComPush           EventType = "xcom_push"
    // Sensors
    EvtSensorPoke         EventType = "sensor_poke"
    EvtSensorReschedule   EventType = "sensor_reschedule"
)
```

---

## §17 REST API

Base: `http://localhost:8080/api/v1`

### DAGs
| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/dags` | List all DAGs with status summary |
| `GET` | `/dags/:dagId` | DAG detail: tasks, edges, schedule, config |
| `GET` | `/dags/:dagId/graph` | Graph structure for React Flow: `{nodes, edges}` |
| `POST` | `/dags/:dagId/trigger` | Manually trigger a run `{conf?}` |
| `POST` | `/dags/:dagId/pause` | Pause scheduling |
| `POST` | `/dags/:dagId/unpause` | Resume scheduling |
| `POST` | `/dags/validate` | Validate a YAML DAG without saving (returns cycle errors) |
| `POST` | `/dags/reload` | Re-scan DAG directory |

### Runs
| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/dags/:dagId/runs` | Run history `?limit=50` |
| `GET` | `/dags/:dagId/runs/:runId` | Run detail with all task instance states |
| `POST` | `/dags/:dagId/runs/:runId/clear` | Clear task states → re-run |
| `DELETE` | `/dags/:dagId/runs/:runId` | Delete run |
| `POST` | `/dags/:dagId/backfill` | Backfill `{start_date, end_date}` |

### Task Instances
| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/dags/:dagId/runs/:runId/tasks/:taskId` | TI detail: state, tries, timings, worker |
| `GET` | `/dags/:dagId/runs/:runId/tasks/:taskId/logs` | Logs (supports `?follow=true` for SSE) |
| `POST` | `/dags/:dagId/runs/:runId/tasks/:taskId/clear` | Reset to NONE → re-schedule |
| `POST` | `/dags/:dagId/runs/:runId/tasks/:taskId/mark` | Force state `{state: "success"\|"failed"\|"skipped"}` |
| `GET` | `/dags/:dagId/runs/:runId/xcom` | All XCom entries for the run |

### Workers (used by remote workers)
| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/workers/register` | Register `{worker_id, capacity, tags}` |
| `POST` | `/workers/:id/heartbeat` | Heartbeat `{active_tasks}` |
| `POST` | `/workers/:id/drain` | Stop accepting new tasks |
| `DELETE` | `/workers/:id` | Deregister |
| `GET` | `/workers` | List all workers with state |
| `POST` | `/tasks/claim` | Claim next task `{worker_id}` → task payload or 204 |
| `POST` | `/tasks/:key/heartbeat` | Extend lease during execution |
| `POST` | `/tasks/:key/complete` | Report result `{state, xcom, logs}` |

### Pools & Admin
| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/pools` | Pool slots: total, used, queued |
| `POST` | `/pools` | Create/update pool `{name, slots}` |
| `GET` | `/deadletter` | Dead letter queue entries |
| `POST` | `/deadletter/:key/replay` | Re-enqueue a dead-lettered task |
| `GET` | `/metrics` | Scheduler metrics: tick duration, queue depth, throughput |
| `GET` | `/scenarios` | List demo scenarios |
| `POST` | `/scenarios/:name/run` | Run demo scenario |

**WebSocket:** `ws://localhost:8080/ws` — all events; optional `?dag_id=` filter

---

## §18 Frontend — React + React Flow

### 18.1 Stack

```jsonc
// frontend/package.json (key deps)
{
  "dependencies": {
    "react": "^18.3.1",
    "react-dom": "^18.3.1",
    "@xyflow/react": "^12.3.0",       // React Flow v12 — DAG canvas
    "@dagrejs/dagre": "^1.1.4",        // auto-layout
    "@tanstack/react-query": "^5.59.0",// server state
    "react-router-dom": "^6.27.0",
    "d3-scale": "^4.0.2",              // Gantt chart axes
    "d3-axis": "^3.0.0",
    "d3-time-format": "^4.1.0",
    "zustand": "^5.0.0",               // WS event → UI state
    "clsx": "^2.1.1",
    "lucide-react": "^0.454.0"         // icons
  },
  "devDependencies": {
    "vite": "^5.4.10",
    "@vitejs/plugin-react": "^4.3.3",
    "typescript": "^5.6.3",
    "tailwindcss": "^3.4.14",
    "@types/d3-scale": "^4.0.8"
  }
}
```

### 18.2 Dagre Layout Helper (with the center→top-left gotcha)

```typescript
// frontend/src/lib/layout.ts
import dagre from '@dagrejs/dagre';
import type { Node, Edge } from '@xyflow/react';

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
      // CRITICAL: dagre gives CENTER coords, React Flow wants TOP-LEFT
      position: { x: p.x - NODE_WIDTH / 2, y: p.y - NODE_HEIGHT / 2 },
    };
  });

  return { nodes: layoutedNodes, edges };
}
```

### 18.3 Custom Task Node

```typescript
// frontend/src/components/TaskNode.tsx
import { Handle, Position, type NodeProps } from '@xyflow/react';

const STATE_STYLES: Record<TaskState, { bg: string; border: string; text: string }> = {
  none:             { bg: 'bg-slate-800',  border: 'border-slate-600',  text: 'text-slate-300' },
  scheduled:        { bg: 'bg-sky-900',    border: 'border-sky-500',    text: 'text-sky-200' },
  queued:           { bg: 'bg-indigo-900', border: 'border-indigo-500', text: 'text-indigo-200' },
  running:          { bg: 'bg-emerald-900',border: 'border-emerald-400',text: 'text-emerald-100' },
  success:          { bg: 'bg-green-900',  border: 'border-green-500',  text: 'text-green-100' },
  failed:           { bg: 'bg-red-900',    border: 'border-red-500',    text: 'text-red-100' },
  upstream_failed:  { bg: 'bg-orange-900', border: 'border-orange-500', text: 'text-orange-100' },
  skipped:          { bg: 'bg-pink-900',   border: 'border-pink-600',   text: 'text-pink-200' },
  up_for_retry:     { bg: 'bg-amber-900',  border: 'border-amber-500',  text: 'text-amber-100' },
  up_for_reschedule:{ bg: 'bg-teal-900',   border: 'border-teal-500',   text: 'text-teal-100' },
  deferred:         { bg: 'bg-violet-900', border: 'border-violet-500', text: 'text-violet-100' },
};

export function TaskNode({ data, selected }: NodeProps<TaskNodeData>) {
  const s = STATE_STYLES[data.state];
  return (
    <div className={clsx('rounded-lg border-2 px-3 py-2 w-[200px]', s.bg, s.border,
                         selected && 'ring-2 ring-white', data.state === 'running' && 'animate-pulse')}>
      <Handle type="target" position={Position.Left} className="!bg-slate-400" />
      <div className="flex items-center gap-2">
        <OperatorIcon type={data.operator} />
        <span className={clsx('font-mono text-sm truncate', s.text)}>{data.taskId}</span>
      </div>
      <div className="flex items-center justify-between mt-1 text-[10px]">
        <span className={s.text}>{data.state}</span>
        {data.tryNumber > 0 && <span className="text-amber-400">try {data.tryNumber}/{data.maxRetries}</span>}
        {data.duration && <span className="text-slate-400">{formatDuration(data.duration)}</span>}
      </div>
      {data.triggerRule !== 'all_success' && (
        <div className="mt-1 text-[9px] text-slate-400 font-mono">{data.triggerRule}</div>
      )}
      <Handle type="source" position={Position.Right} className="!bg-slate-400" />
    </div>
  );
}
```

---

## §19 Frontend — Seven Views

### View 1: DAG Canvas (React Flow) — the centerpiece

- Full React Flow canvas with `TaskNode` custom nodes, auto-laid-out by dagre (LR default, toggle to TB)
- **Live state colors** updated over WebSocket: nodes change color as tasks progress
- **Running tasks pulse** (Tailwind `animate-pulse`)
- **Animated edges** while an upstream task is running (`animated: true`)
- **Skip propagation** shown with dashed gray edges
- Controls: zoom, fit-view, minimap, layout direction toggle
- Click node → opens the Task Detail Drawer (View 3)
- Hover edge → tooltip showing the trigger rule governing that dependency
- Toolbar: Trigger Run · Pause/Unpause · Clear Run · Backfill
- Critical path highlight toggle: computes longest path by duration and outlines it

### View 2: Run History (Grid View)

Airflow's grid view equivalent — the most useful operational screen:
- X-axis: DAG runs (most recent right); Y-axis: task IDs (topological order)
- Each cell = one task instance, colored by state
- Column header = run ID + logical date + overall run state
- Click cell → task detail drawer; click column header → load that run into the DAG canvas
- Hover shows duration + try count
- Scroll horizontally through history; sticky task-ID column

### View 3: Task Detail Drawer

Slide-over panel triggered by node/cell click:
- Header: `dag_id / run_id / task_id` + state badge
- Timings: queued at, started at, ended at, duration, next retry at
- Try history: table of all attempts with state, duration, worker, failure reason
- Config: operator type + resolved config (with templates rendered)
- Upstream/downstream lists with their current states
- **Trigger rule evaluation trace**: shows the exact `UpstreamCounts` and the decision
  ```
  trigger_rule: all_success
  upstream: extract_users=success, extract_orders=failed, wait_for_file=success
  counts: {total:3, success:2, failed:1, skipped:0, done:3}
  decision: UPSTREAM_FAILED  (failed > 0 makes all_success unsatisfiable)
  ```
- XCom pushed by this task
- Actions: Clear · Mark Success · Mark Failed · View Logs

### View 4: Live Log Viewer

- Streaming log lines over SSE (`?follow=true`) or WebSocket
- Auto-scroll with pause-on-scroll-up
- ANSI color code rendering
- Search/filter within logs
- Per-try log tabs (try 1, try 2, try 3…)
- Download logs button

### View 5: Gantt Chart (D3 inside React)

- X-axis: wall time (`d3-scaleTime` + `d3-axisBottom`)
- Y-axis: task IDs in topological order
- Bars: `queued` duration (light) + `running` duration (solid), colored by final state
- Retry attempts shown as separate stacked bars
- Critical path highlighted with a thicker outline
- Hover bar → tooltip with exact timings
- Reveals scheduling gaps: time between "deps satisfied" and "worker claimed"

### View 6: Worker Fleet

- Card grid of registered workers
- Per worker: ID, hostname, state badge, capacity bar (active/total), tags, last heartbeat age
- Heartbeat freshness indicator: green (<5s), yellow (<15s), red (>15s = about to be reaped)
- Currently executing tasks listed per worker (click → task detail)
- **Kill Worker** button (demo): simulate a worker crash and watch the Reaper requeue its tasks
- Timeline strip: worker online/offline history

### View 7: Scenarios + Metrics Dashboard

**Scenario runner** (dropdown + Run + Speed slider + Step Mode):
| Scenario | Demonstrates |
|----------|--------------|
| `simple_linear` | A → B → C, all succeed |
| `fan_out_fan_in` | 1 → 4 parallel → 1 join; parallelism visible |
| `retry_storm` | Task fails 3× then succeeds; exponential backoff timing visible in Gantt |
| `upstream_failure` | Middle task fails; downstream → `upstream_failed`; `all_done` cleanup still runs |
| `branch_skip` | Branch operator; untaken path → `skipped`; skip propagates downstream |
| `trigger_rules` | Same DAG with 6 different trigger rules; side-by-side outcome comparison |
| `worker_crash` | Kill a worker mid-task; Reaper detects zombie; task requeued and completes |
| `pool_contention` | 10 tasks, pool of 3 slots; queueing behavior visible |
| `sensor_wait` | Reschedule-mode sensor; worker slot released between pokes |
| `backfill` | Catchup enabled; 7 historical runs created and executed |
| `cycle_detection` | Load an invalid DAG; show the exact cycle path in the error |
| `dead_letter` | Task exhausts retries; lands in DLQ; replay it manually |

**Metrics cards:**
- Scheduler tick duration (p50/p99) — should stay under 100ms
- Queue depth (pending / in-flight)
- Task throughput (tasks/min)
- Success rate (last 100 tasks)
- Active workers / total capacity
- Pool utilization bars
- Zombie detections (count)
- Dead letter queue size

---

## §20 File Structure

```
dag-scheduler/
├── cmd/
│   ├── server/main.go            # API server + scheduler + local executor
│   └── worker/main.go            # standalone remote worker binary
├── internal/
│   ├── dag/
│   │   ├── model.go              # DAG, TaskDef, OperatorType
│   │   ├── parser.go             # YAML parsing + validation
│   │   ├── graph.go              # Kahn's topo sort, cycle detection, findCycle
│   │   ├── registry.go           # in-memory DAG registry + hot reload (fsnotify)
│   │   └── schedule.go           # cron parsing, NextSchedule, catchup logic
│   ├── state/
│   │   └── state.go              # TaskState, RunState, transition table
│   ├── scheduler/
│   │   ├── scheduler.go          # main tick loop
│   │   ├── triggerrule.go        # EvaluateTriggerRule (all 11 rules)
│   │   ├── retry.go              # NextRetryDelay with jitter
│   │   ├── reaper.go             # zombie detection, lease expiry
│   │   └── pool.go               # PoolManager, slot acquisition
│   ├── queue/
│   │   ├── queue.go              # TaskQueue with leases
│   │   └── heap.go               # priority heap implementation
│   ├── executor/
│   │   ├── executor.go           # Executor interface
│   │   ├── local.go              # LocalExecutor (goroutine pool)
│   │   ├── remote.go             # RemoteExecutor (HTTP worker protocol)
│   │   └── worker_registry.go    # WorkerRegistration, heartbeat tracking
│   ├── operator/
│   │   ├── operator.go           # Operator interface, ExecRequest/ExecResult
│   │   ├── shell.go
│   │   ├── http.go
│   │   ├── python.go
│   │   ├── sensor.go             # poke + reschedule modes
│   │   ├── branch.go
│   │   └── noop.go
│   ├── xcom/
│   │   └── xcom.go
│   ├── template/
│   │   └── render.go             # {{ ds }}, {{ run_id }}, {{ xcom(...) }}
│   ├── store/
│   │   ├── store.go              # MetadataStore interface
│   │   ├── memory.go             # in-memory implementation
│   │   ├── sqlite.go             # SQLite implementation
│   │   └── models.go             # DagRun, TaskInstance, DeadLetterEntry
│   ├── simulation/
│   │   └── scenarios.go          # 12 demo scenarios
│   └── events/
│       └── bus.go
├── gateway/
│   ├── server.go
│   ├── rest.go
│   ├── websocket.go
│   └── sse.go                    # log streaming
├── dags/                         # YAML DAG definitions
│   ├── etl_pipeline.yaml
│   ├── ml_training.yaml
│   └── examples/
├── frontend/
│   ├── index.html
│   ├── vite.config.ts
│   ├── tailwind.config.ts
│   └── src/
│       ├── main.tsx
│       ├── App.tsx
│       ├── api/
│       │   ├── client.ts         # fetch wrapper
│       │   ├── queries.ts        # TanStack Query hooks
│       │   └── types.ts
│       ├── lib/
│       │   ├── layout.ts         # dagre helper
│       │   └── format.ts
│       ├── store/
│       │   └── events.ts         # zustand store fed by WebSocket
│       ├── ws/
│       │   └── client.ts
│       ├── components/
│       │   ├── TaskNode.tsx
│       │   ├── DagCanvas.tsx     # View 1
│       │   ├── GridView.tsx      # View 2
│       │   ├── TaskDrawer.tsx    # View 3
│       │   ├── LogViewer.tsx     # View 4
│       │   ├── GanttChart.tsx    # View 5
│       │   ├── WorkerFleet.tsx   # View 6
│       │   └── ScenarioPanel.tsx # View 7
│       └── styles/index.css
├── test/
│   ├── unit/
│   │   ├── graph_test.go
│   │   ├── triggerrule_test.go
│   │   ├── retry_test.go
│   │   ├── schedule_test.go
│   │   └── queue_test.go
│   └── integration/
│       ├── scheduler_test.go
│       ├── worker_crash_test.go
│       ├── retry_test.go
│       └── branch_skip_test.go
├── config.yaml
├── go.mod
└── Makefile
```

---

## §21 Configuration

```yaml
scheduler:
  interval: "1s"                    # tick frequency
  parallelism: 32                   # global max concurrent tasks
  max_tis_per_query: 512            # candidates considered per tick
  dag_dir: "./dags"
  dag_reload_interval: "30s"

executor:
  type: "local"                     # local | remote
  local_workers: 8
  lease_duration: "60s"             # task lease before considered zombie
  heartbeat_interval: "10s"         # worker → server

reaper:
  interval: "5s"
  worker_heartbeat_timeout: "30s"   # no heartbeat → worker offline
  queued_task_timeout: "5m"         # stuck in QUEUED → retry

retry:
  default_retries: 3
  default_delay: "30s"
  default_backoff: true
  default_backoff_max: "10m"

pools:
  default: 16
  heavy_compute: 4
  api_calls: 8

store:
  type: "sqlite"                    # memory | sqlite
  path: "./data/scheduler.db"

xcom:
  max_value_bytes: 49152            # 48KB

gateway:
  port: 8080
  ws_buffer: 1024
  cors_origins: ["http://localhost:5173"]

frontend:
  dev_port: 5173
```

---

## §22 Correctness Properties

1. **Acyclicity enforced at parse time.** A DAG containing a cycle is rejected before it can ever be scheduled; the error names the exact cycle path.

2. **Topological execution order.** For every edge `u → v`, task `u` reaches a terminal state before `v` transitions out of `NONE` — unless `v`'s trigger rule explicitly permits otherwise.

3. **State machine validity.** Every state transition is present in `validTransitions`. Invalid transitions are rejected and logged, never silently applied.

4. **At-least-once execution.** Every task instance in a completed DAG run has executed at least once. A worker crash never causes a task to be silently dropped — the Reaper requeues it.

5. **Lease exclusivity.** At most one worker holds a valid lease on a task instance at a time. `Ack`/`ExtendLease` from a non-owner is rejected.

6. **Retry bound.** A task instance is executed at most `max_retries + 1` times before reaching terminal `FAILED` and entering the dead letter queue.

7. **Concurrency limits respected.** At no point do running+queued tasks exceed global `parallelism`, per-DAG `max_active_tasks`, or per-pool slot count.

8. **Skip propagation.** When a branch is not taken, all tasks reachable only through that branch reach `SKIPPED`, not `NONE` (no orphaned pending tasks).

9. **Run finalization.** A DAG run transitions to `success` iff all leaf tasks are `success` or `skipped`; to `failed` iff any leaf is `failed`/`upstream_failed`.

10. **Backfill determinism.** With `catchup: true`, the set of runs created for a given `[start_date, now]` window is deterministic and gap-free.

---

## §23 Performance Targets

| Metric | Target |
|--------|--------|
| Scheduler tick duration (100 DAGs, 1000 tasks) | < 100ms p99 |
| Task queue claim latency | < 5ms |
| DAG parse + validate (50-task DAG) | < 10ms |
| Cycle detection (1000-node graph) | < 5ms (O(V+E)) |
| Task throughput (local executor, noop tasks) | > 500 tasks/s |
| WebSocket event → UI update | < 50ms |
| React Flow render (200-node DAG) | < 16ms per frame |
| Zombie detection latency | < reaper_interval + lease_duration |
| Worker registration → first task claim | < 1s |
