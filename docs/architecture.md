# Architecture

This document describes the internal design of DAG Scheduler — how data flows from a YAML file through scheduling, execution, and back to the UI.

---

## Components

```
dag-scheduler/
├── cmd/server/      API server + scheduler + local executor
├── cmd/worker/      Standalone remote worker binary
├── internal/
│   ├── dag/         Parser, graph algorithms, registry, hot reload
│   ├── scheduler/   Tick loop, trigger rules, retry, reaper, pool
│   ├── queue/       Priority heap + lease management
│   ├── executor/    Local (goroutines) and Remote (HTTP) executors
│   ├── operator/    Shell, HTTP, Python, Sensor, Branch, Noop
│   ├── store/       MetadataStore interface, SQLite + memory impls
│   ├── xcom/        Cross-task data store
│   ├── template/    Template rendering ({{ ds }}, {{ xcom(...) }})
│   ├── events/      Pub/sub event bus
│   └── simulation/  Demo scenario scripts
└── gateway/         REST + WebSocket + SSE handlers
```

---

## Scheduler Loop

The scheduler runs as a single goroutine on a 1-second ticker. Each tick performs five phases in order:

```
tick()
  1. createDagRuns     — cron evaluation, catchup, max_active_runs
  2. scheduleDagRun    — trigger rule evaluation per active run (topo order)
  3. enqueueReadyTasks — concurrency limits → task queue
  4. processRetries    — move UP_FOR_RETRY tasks whose backoff elapsed
  5. finalizeDagRuns   — mark complete runs success/failed
```

**Why single-goroutine?** Airflow's critical section that evaluates trigger rules and enqueues tasks is intentionally serialized to avoid double-enqueue races. The same property holds here. The scheduler goroutine never blocks on I/O — the store interface is synchronous but the SQLite driver completes fast enough for the 1-second tick budget.

### Cron + Catchup

For each scheduled DAG, the scheduler finds the next logical date after the last completed run. If `catchup: true`, it creates runs for all uncovered intervals up to now (bounded by `max_active_runs`). If `catchup: false`, it jumps to the most recent schedule interval.

Airflow semantics: a run for interval `[T, T+interval)` is triggered *after* `T+interval` has elapsed — the scheduler confirms `intervalEnd.Before(now)` before creating a run.

### Trigger Rule Evaluation

For each active run, the scheduler walks tasks in **topological order** (Kahn's result, deterministic tie-break). For each task in state `none`:

1. Count upstream states (`UpstreamCounts`)
2. Call `EvaluateTriggerRule(rule, counts)` → `DecisionRun | DecisionSkip | DecisionUpstreamFailed | DecisionWait`
3. Apply the transition

Walking topologically ensures upstream decisions propagate within a single tick (e.g. a `skipped` upstream immediately informs the downstream trigger rule evaluation without waiting for the next tick).

### Concurrency Limits

Before transitioning a task to `queued`, three limits are checked atomically (pool lock held):

1. **Global parallelism** — `running + queued < cfg.Parallelism`
2. **Per-DAG limit** — `running tasks in dag < dag.MaxActiveTasks`
3. **Pool slots** — `pool.Used < pool.Total`

Candidates are sorted by `priority DESC, logical_date ASC` (oldest runs first, within the same priority).

---

## Task Queue

The queue is a priority heap wrapped with a mutex and a lease map:

```
pending  []*QueuedTask   — heap, ordered by (priority, enqueued_at)
inFlight map[Key]*Task   — claimed tasks with active leases
```

**Claim** atomically pops from the heap and sets a lease deadline. **Ack** removes from `inFlight`. **ExtendLease** updates the deadline (called by worker heartbeat). **ExpiredLeases** scans `inFlight` for tasks whose deadline has passed — called by the Reaper.

Lease exclusivity invariant: at most one `inFlight` entry exists per `TaskInstanceKey`. This is guaranteed because `Claim` moves from `pending` to `inFlight`, never adding to `inFlight` twice.

---

## Reaper

The Reaper runs every 5 seconds. It handles three failure modes:

1. **Expired leases** — worker called `Claim` but never `Ack`'d before `LeaseUntil`. Task gets `UP_FOR_RETRY` (or `FAILED` if retries exhausted).
2. **Stuck QUEUED** — task has been in `queued` state longer than `queued_task_timeout` (worker never claimed it).
3. **Execution timeout** — task has been `running` longer than its `execution_timeout`.

For each zombie, the Reaper increments `TryNumber` and transitions to `UP_FOR_RETRY`, which the scheduler picks up in the next tick's `processRetries` phase.

---

## Execution Modes

### Local Executor

Worker goroutines inside the server process. Each goroutine polls the task queue every 200ms with `Claim(workerID, leaseDuration)`. On claim, it calls the appropriate operator's `Execute` method, then calls `Ack` and records the result.

Suitable for: development, single-machine deployments, low-volume production.

### Remote Executor

Workers are separate OS processes (or containers). They communicate with the server over HTTP:

```
POST /workers/register         → receive worker_id, capacity
loop:
  POST /tasks/claim             → task payload or 204 (nothing ready)
  POST /tasks/:key/heartbeat   → every heartbeat_interval (extends lease)
  POST /tasks/:key/complete    → terminal state, xcom values, logs
```

The server's Reaper monitors heartbeats. A worker with no heartbeat for `worker_heartbeat_timeout` is marked offline; its in-flight tasks have their leases checked and requeued.

Suitable for: multi-node deployments, container orchestration, Python task isolation.

---

## DAG Registry and Hot Reload

The registry is a `sync.RWMutex`-protected `map[string]*dag.DAG`. On startup, it scans the DAG directory and parses all YAML files. An `fsnotify` watcher fires on file changes; the affected file is re-parsed and the registry is updated under the write lock.

A reload callback is invoked with `(dagID, error)` so the gateway can push `dag_parsed` or `dag_parse_error` events over WebSocket.

---

## State Machine

Tasks have 9 states. Transitions are validated against an explicit table:

| From | Allowed To |
|---|---|
| `none` | `scheduled`, `skipped`, `upstream_failed` |
| `scheduled` | `queued`, `skipped`, `upstream_failed` |
| `queued` | `running`, `up_for_retry`, `failed` |
| `running` | `success`, `failed`, `up_for_retry`, `up_for_reschedule`, `deferred` |
| `up_for_retry` | `scheduled`, `failed` |
| `up_for_reschedule` | `scheduled` |
| `deferred` | `scheduled`, `failed` |
| `success`, `failed`, `upstream_failed`, `skipped` | *(terminal — no transitions)* |

An invalid transition is rejected and logged; it never silently mutates state.

---

## Event Bus

A non-blocking pub/sub bus. Subscribers receive events on buffered channels. A slow subscriber's channel fills and the publish skips it (events are advisory — the UI can tolerate missing a tick event; it must not block the scheduler).

The gateway subscribes one channel per WebSocket connection and fans out. Each connection can filter by `dag_id` to reduce noise.

---

## Correctness Properties

1. **Acyclicity at parse time** — a DAG with a cycle is rejected before it can be scheduled; the error names the cycle path.
2. **Topological execution order** — for every edge `u → v`, `u` reaches terminal state before `v` leaves `none`.
3. **State machine validity** — every transition is in the table; invalid transitions are rejected.
4. **At-least-once execution** — a worker crash never drops a task; the Reaper requeues it.
5. **Lease exclusivity** — at most one worker holds a valid lease at a time.
6. **Retry bound** — a task executes at most `max_retries + 1` times before entering the dead letter queue.
7. **Concurrency limits respected** — running+queued never exceeds global parallelism, per-DAG limit, or pool capacity.
8. **Skip propagation** — all tasks reachable only through a non-taken branch reach `skipped`, not `none`.

---

## Performance Notes

- The scheduler tick is designed to complete in under 100ms at 100 DAGs / 1000 tasks. The bottleneck is `ListScheduledTaskInstances` — the SQLite query is bounded by `max_tis_per_query` (default 512).
- The task queue heap operations are O(log N) with the mutex held briefly. Claim latency target is < 5ms.
- The WebSocket event bus is non-blocking by design. A backed-up UI client never slows the scheduler.
- React Flow renders at 60fps for DAGs up to ~200 nodes on modern hardware (dagre layout is recomputed only on DAG structure change, not on state updates).
