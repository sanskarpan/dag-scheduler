# DAG Scheduler

**Airflow semantics. Without the overhead.**

A production-grade DAG orchestration engine in Go. Cron scheduling, 11 trigger rules, distributed workers with lease-based at-least-once delivery, sensors, XCom, dead-letter queues — shipped as two static binaries and a React Flow UI.

[![CI](https://github.com/sanskarpan/dag-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/sanskarpan/dag-scheduler/actions/workflows/ci.yml)
[![Go 1.26](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Go Report Card](https://goreportcard.com/badge/github.com/sanskarpan/dag-scheduler)](https://goreportcard.com/report/github.com/sanskarpan/dag-scheduler)

```bash
# server + 2 workers + UI — everything in one command
git clone https://github.com/sanskarpan/dag-scheduler
cd dag-scheduler && docker compose up

# server   | scheduler started, tick=1s parallelism=32
# worker-1 | registered capacity=4 tags=[]
# worker-2 | registered capacity=4 tags=[]
# server   | listening on :8080
```

---

## Why

Apache Airflow needs Python, PostgreSQL, Redis, and a broker. Temporal needs the JVM and Elasticsearch. DAG Scheduler delivers the same scheduling model — cron, backfill, trigger rules, retries, sensors — as a single Go binary with an embedded SQLite database.

|                      | Apache Airflow 2.x              | Temporal                        | Prefect 3                  | **DAG Scheduler**                   |
|----------------------|---------------------------------|---------------------------------|----------------------------|-------------------------------------|
| **Runtime**          | Python 3 + Celery/K8s executor  | JVM (Go server + Java/TS SDK)   | Python 3 + Prefect server  | Single Go binary                    |
| **Required infra**   | PostgreSQL + Redis + broker     | PostgreSQL + Elasticsearch      | PostgreSQL or SQLite        | SQLite — embedded, zero config      |
| **DAG definition**   | Python code (imperative)        | Code — Go, Java, TS, Python     | Python with decorators     | YAML — declarative, diff-friendly   |
| **Hot reload**       | Scheduler restart               | New binary deploy               | Re-deploy flow             | fsnotify — zero-downtime, sub-second|
| **Trigger rules**    | 11 built-in rules               | Custom workflow code            | Limited                    | 11 rules, Airflow-matching          |
| **Sensor operators** | Yes (poke + reschedule)         | Signals / queries               | Yes                        | Yes (poke + reschedule)             |
| **Dead letter queue**| Manual zombie recovery          | Visibility timeout              | Crash detection            | Built-in DLQ + one-call replay      |
| **Setup time**       | 30–60 min                       | 30–60 min                       | 10–30 min                  | **< 2 minutes**                     |
| **Memory footprint** | ~1–2 GB                         | ~2–4 GB                         | ~500 MB                    | **~30 MB server + ~8 MB worker**    |

---

## How It Works

The entire scheduling engine is a single goroutine on a 1-second ticker. Each tick is five deterministic phases, executed in order, against a shared SQLite store. No message bus. No distributed coordination protocol. No split-brain.

### The five phases

**Phase 1 — Create DAG Runs**

For each scheduled DAG, compute the next logical date after the last completed run. If `catchup: true`, create runs for every uncovered cron interval between then and now — bounded by `max_active_runs`. A run covers interval `[T, T+interval)` and is triggered only after `T+interval` has elapsed (Airflow semantics: you schedule the *end* of an interval, not the start).

**Phase 2 — Evaluate Trigger Rules**

Walk each active run's tasks in topological order (Kahn's result, deterministic tie-break). For each task in state `none`: count upstream states, call `EvaluateTriggerRule`, apply the decision — `scheduled`, `skipped`, or `upstream_failed`. Topological order means upstream decisions propagate within a single tick.

**Phase 3 — Enqueue Ready Tasks**

Under a pool lock, scan scheduled tasks sorted by `priority DESC, logical_date ASC`. For each candidate check three limits atomically: global parallelism, per-DAG `max_active_tasks`, pool slots. Transition passing tasks to `queued` and push to the priority heap.

**Phase 4 — Process Retries**

Load all `up_for_retry` tasks whose `next_retry_at` has elapsed. Transition them back to `scheduled` with an incremented `try_number`. They will be enqueued in Phase 3 on the next iteration.

**Phase 5 — Finalize DAG Runs**

Check if all tasks in a run are terminal. If all leaf tasks are `success` or `skipped` the run is marked `success`. If any leaf is `failed` or `upstream_failed`, the run is `failed`. The event bus fires `dag_run_success` or `dag_run_failed` — the UI updates in real time.

```go title="internal/scheduler/scheduler.go"
func (s *Scheduler) tick(ctx context.Context) error {
    // Phase 1: create scheduled DAG runs (cron + catchup)
    if err := s.createDagRuns(ctx); err != nil { return err }

    // Phase 2: evaluate trigger rules for active runs
    runs, err := s.store.ListActiveDagRuns(ctx)
    if err != nil { return err }
    for _, run := range runs {
        if err := s.scheduleDagRun(ctx, run); err != nil { return err }
    }

    // Phase 3: fill executor slots, respect concurrency limits
    if err := s.enqueueReadyTasks(ctx); err != nil { return err }

    // Phase 4: re-schedule tasks whose retry backoff elapsed
    if err := s.processRetries(ctx); err != nil { return err }

    // Phase 5: finalize completed DAG runs
    if err := s.finalizeDagRuns(ctx, runs); err != nil { return err }
    return nil
}
```

### Task Instance Lifecycle

```
YAML parsed ──────────────────────────────────────────────────────────
              │
              ▼
DAGRegistry ──► Scheduler creates DagRun + TaskInstances (state=none)
                      │
                      ▼  each 1s tick, topological order
           trigger rule satisfied ──► state=scheduled
           trigger rule unsatisfiable ──► state=skipped | upstream_failed
                      │
                      ▼  concurrency limits pass
                   state=queued ──► TaskQueue (priority heap)
                      │
                      ▼  worker claims (lease set)
                   state=running
                      │
      ┌───────────────────────────────┐
      ▼               ▼               ▼
 state=success   state=failed   state=up_for_retry
                      │               │
             retries exhausted   backoff elapsed
                      ▼               ▼
               DeadLetterQueue  state=scheduled

Reaper (5s tick): lease expired ──► state=up_for_retry (zombie detection)
```

### Task States

All nine task states:

| State | Description |
|---|---|
| `none` | Initial state — trigger rule not yet evaluated |
| `scheduled` | Trigger rule satisfied — waiting for an executor slot |
| `queued` | In the priority heap — worker will claim it |
| `running` | A worker holds a valid lease |
| `success` | Completed with exit code 0 / 2xx response |
| `failed` | Completed with error — retries exhausted |
| `up_for_retry` | Failed but retries remain — waiting for backoff |
| `skipped` | Trigger rule decided skip, or branch not taken |
| `upstream_failed` | An upstream task failed and this task propagates it |

Every transition is validated against an explicit table. Invalid transitions are rejected and logged — never silently applied. Terminal states (`success`, `failed`, `upstream_failed`, `skipped`) have no outgoing transitions.

---

## Features

### Cron Scheduling & Backfill

Full cron expression support via `robfig/cron`. Aliases: `@daily`, `@hourly`, `@weekly`, `@monthly`, `@once`. With `catchup: true`, all missed intervals since `start_date` are backfilled automatically — each as a separate run. Cap concurrency with `max_active_runs`. Deterministic: same inputs always produce the same run set.

### Sensor Operators (Poke & Reschedule)

**Poke mode** holds a worker slot between checks — use for waits under a few minutes. **Reschedule mode** returns `up_for_reschedule` between pokes, releasing the worker slot. The scheduler reschedules the task after `poke_interval` elapses. Supports `file`, `http`, and `xcom` sensor types. Prevents worker starvation on long-running waits.

### Branch Operator & Skip Propagation

The branch operator evaluates a template condition and returns one downstream task ID. All other branches transition to `skipped`. Skip propagates recursively through `all_success` downstream tasks. Tasks with `trigger_rule: all_done` still execute — enabling always-run cleanup nodes regardless of branch outcome.

### XCom — Cross-Task Data Passing

Key-value store scoped to `(dag_id, run_id, task_id, key)`. Shell and HTTP operators push stdout/response body automatically. Python operators push all top-level JSON keys. Template access in any config field via `{{ xcom('upstream_task', 'result_key') }}`. 48 KB per value — for large data, push a path or URL.

### Dead Letter Queue & Replay

Tasks that exhaust `max_retries` are quarantined in the DLQ with their failure reason and timestamp. Inspect via `GET /deadletter`. Replay with a single `POST /deadletter/:key/replay` — resets try count and requeues for a fresh execution.

### Hot Reload via fsnotify

Drop, modify, or delete a YAML file in the DAG directory — the registry updates within milliseconds. No server restart. Parse errors emit a `dag_parse_error` WebSocket event with the exact problem; valid DAGs emit `dag_parsed`.

### WebSocket Event Bus — 30+ Event Types

Every scheduler decision, task state transition, worker heartbeat, lease expiry, and sensor poke is published as a typed event. The React Flow UI subscribes and updates node colors in real time — no polling. The bus is non-blocking: a slow client never delays the scheduler.

### React Flow UI — 7 Views

- DAG canvas with live node colors
- Run history grid (Airflow-style, X=runs, Y=tasks)
- Task detail drawer with trigger rule trace
- D3 Gantt chart showing queued vs. running duration and critical path
- Streaming log viewer with ANSI colors
- Worker fleet with heartbeat freshness indicators
- Scenario runner with 12 built-in demos

---

## All 11 Trigger Rules

Trigger rules determine when a task should run, skip, or mark itself as upstream-failed — based on the states of its upstream tasks. All 11 are implemented with exact Airflow semantics.

!!! info "How evaluation works"
    On every scheduler tick, for each task in state `none`, the scheduler tallies upstream states into counts: `total`, `success`, `failed`, `upstream_failed`, `skipped`, `done` (all terminal). `EvaluateTriggerRule(rule, counts)` returns `DecisionRun`, `DecisionSkip`, `DecisionUpstreamFailed`, or `DecisionWait`.

| Rule | Runs when | Skips when | Upstream-fails when | Use case |
|---|---|---|---|---|
| `all_success` *(default)* | All upstream succeeded | Any upstream skipped | Any upstream failed | Normal pipeline steps |
| `all_failed` | All upstream failed/upstream_failed | Any succeeded, or not all failed | — | Fallback on total failure |
| `all_done` | All upstream are terminal (any state) | — | — | Always-run cleanup |
| `all_done_min_one_success` | All done, ≥1 succeeded | All done but none succeeded | — | Partial success required |
| `one_success` | ≥1 upstream succeeded | All done, none succeeded | — | First-success-wins |
| `one_failed` | ≥1 upstream failed | All done, none failed | — | Error alerting branch |
| `one_done` | ≥1 upstream is terminal | — | — | Start early, don't wait all |
| `none_failed` | All done, none failed/upstream_failed | — | Any upstream failed | Allow skips, block failures |
| `none_failed_min_one_success` | All done, none failed, ≥1 succeeded | All done, none succeeded | Any upstream failed | Post-branch join node |
| `none_skipped` | All done, none skipped | Any upstream skipped | — | Require every path taken |
| `always` | Immediately (ignores upstream) | — | — | Independent side effects |

!!! warning "Documented edge case"
    With `all_success`, if one upstream is `skipped` and another is `failed`, `upstream_failed` wins — the check for `failed > 0` precedes the check for `skipped > 0`. This matches Airflow's behavior.

### Branch + trigger rule example

```yaml
tasks:
  - task_id: quality_check
    operator: python

  - task_id: route
    operator: branch
    config:
      condition: "{{ xcom('quality_check','pass') }}"
      if_true:  load_prod
      if_false: load_quarantine
    depends_on: [quality_check]

  - task_id: load_prod
    operator: shell
    depends_on: [route]

  - task_id: load_quarantine
    operator: shell
    depends_on: [route]

  - task_id: notify
    operator: http
    trigger_rule: none_failed_min_one_success  # correct join rule after branch
    depends_on: [load_prod, load_quarantine]

  - task_id: cleanup
    operator: shell
    trigger_rule: all_done  # always runs regardless of branch outcome
    depends_on: [notify]
```

`none_failed_min_one_success` is the correct trigger rule for a join node after a branch: it runs if neither branch errored and at least one succeeded, skips if the upstream was all-skipped, and upstream-fails if anything failed.

---

## Operators

### Shell

Runs a command via `sh -c`. Exit code 0 = `success`. Stdout/stderr streamed live.

```yaml
- task_id: transform
  operator: shell
  config:
    command: "python transform.py --date {{ ds }}"
  execution_timeout: "15m"
  retries: 3
  retry_delay: "30s"
  retry_backoff: true
```

### HTTP

Makes an HTTP request. 2xx = `success`. Response body pushed to XCom key `response`.

```yaml
- task_id: call_api
  operator: http
  config:
    url: "https://api.example.com/ingest"
    method: POST
    headers:
      Authorization: "Bearer {{ xcom('auth','token') }}"
      Content-Type: application/json
    body: '{"date":"{{ ds }}"}'
    timeout: "30s"
    success_codes: [200, 202]
```

### Python

Executes a Python script as a subprocess. JSON printed to stdout is parsed — each top-level key pushed as a separate XCom entry.

```yaml
- task_id: validate
  operator: python
  config:
    code: |
      import json
      rows = int("{{ xcom('extract','row_count') }}")
      print(json.dumps({"pass": rows > 1000, "row_count": rows}))
  # pushes xcom keys: pass, row_count
```

### Sensor

Polls a condition until satisfied or timeout expires. Two modes: **poke** (holds worker slot) and **reschedule** (releases slot between pokes).

```yaml
- task_id: wait_for_upload
  operator: sensor
  config:
    type: file
    path: "/data/uploads/{{ ds_nodash }}.csv"
    poke_interval: "30s"
    timeout: "4h"
    mode: reschedule  # releases worker slot between pokes
```

### Template Variables

| Expression | Example | Description |
|---|---|---|
| `{{ ds }}` | `2026-01-15` | Logical date, YYYY-MM-DD |
| `{{ ds_nodash }}` | `20260115` | Logical date without dashes |
| `{{ ts }}` | `2026-01-15T00:00:00Z` | Logical date, RFC3339 |
| `{{ run_id }}` | `scheduled__2026-01-15T02:00:00Z` | Unique run identifier |
| `{{ dag_id }}` | `etl_pipeline` | DAG identifier |
| `{{ task_id }}` | `transform` | Current task identifier |
| `{{ xcom('task', 'key') }}` | `0.97` | XCom value from an upstream task |

---

## Architecture

The scheduler, executor, event bus, and HTTP gateway all live in one binary. Each concern is a goroutine. State is shared only through the MetadataStore and explicitly documented mutexes.

```
Browser (React + React Flow + D3)
        │ REST + WebSocket
        ▼
API Server (:8080)
        │
  ┌─────┼──────────────────────┐
  ▼     ▼                      ▼
DAGRegistry  Scheduler  MetadataStore
(fsnotify)   (1s tick)   (SQLite WAL)
               │
               ▼
         TaskQueue
         (heap + leases)
               │
     ┌─────────┼─────────┐
     ▼         ▼         ▼
Worker-1  Worker-2  Worker-N
(local goroutines or remote HTTP)
     │
     ▼
EventBus → WebSocket → Browser

Reaper (5s tick)
  → expired leases → requeue
  → stuck QUEUED → retry
  → execution timeout → fail
```

### Concurrency Control

Three independent limits gate task execution, checked atomically under the pool lock in Phase 3:

| Limit | Config key | Description |
|---|---|---|
| Global parallelism | `scheduler.parallelism` (default 32) | Running + queued tasks across all DAGs |
| Per-DAG limit | `max_active_tasks` per DAG | Tasks within one DAG run |
| Pool slots | `pools.<name>` (default 16) | Named resource pools (e.g. API rate limit, GPU) |

### Two Executor Modes

**Local:** goroutine pool inside the server — poll every 200ms, zero config. Set `--executor=local --workers=8`.

**Remote:** external worker processes communicate over HTTP — `register → claim → heartbeat → complete`. No message broker needed; the lease system provides at-least-once delivery. Set `--executor=remote` and run worker binaries separately.

---

## Fault Tolerance

### Exponential Backoff Formula

```go
// Full jitter: prevents thundering herd on mass failure
func NextRetryDelay(base time.Duration, attempt int, backoff bool, max time.Duration) time.Duration {
    if !backoff { return base }
    exp := float64(base) * math.Pow(2, float64(attempt-1))
    if max > 0 && time.Duration(exp) > max { exp = float64(max) }
    floor := exp * 0.1
    return time.Duration(floor + rand.Float64()*(exp-floor))
}
```

### Retry Scenarios

!!! info "Worker crash mid-task"
    Reaper detects expired lease → task moves to `up_for_retry` → backoff elapses → `scheduled` → claimed by another worker. Detection latency: up to `reaper_interval + lease_duration` (default ~65s).

!!! info "Execution timeout"
    If a task runs longer than `execution_timeout`, the worker sends SIGKILL and reports `failed`. The scheduler transitions to `up_for_retry` if retries remain.

!!! info "Retries exhausted"
    Task transitions to `failed` and is pushed to the dead letter queue with the failure reason. Downstream tasks see `upstream_failed` or handle it via `trigger_rule: all_done`.

!!! info "Stuck in QUEUED"
    If a task stays `queued` longer than `reaper.queued_task_timeout` (default 5m) — no worker claimed it — the Reaper moves it back to `up_for_retry`.

### Default retry configuration

| Field | Default | Description |
|---|---|---|
| `retries` | `3` | Maximum retry attempts before DLQ |
| `retry_delay` | `30s` | Base delay (first retry) |
| `retry_backoff` | `true` | Enable exponential backoff with full jitter |
| `retry_backoff_max` | `10m` | Cap on computed backoff delay |
| `execution_timeout` | — | Per-task timeout; SIGKILL on expiry |

---

## Performance

Measured on a single machine (8-core, 16 GB RAM). SQLite WAL mode.

| Metric | Target | Condition |
|---|---|---|
| Scheduler tick p99 | < 100ms | 100 DAGs, 1000 tasks |
| Task queue claim | < 5ms | Heap pop + mutex |
| DAG parse + validate | < 10ms | 50-task DAG |
| Cycle detection | < 5ms | 1000-node graph, O(V+E) |
| Task throughput | > 500/s | Noop tasks, local executor |
| WS event → UI update | < 50ms | Event bus → React Flow rerender |
| Server RSS | ~30 MB | 32 local workers, 100 DAGs |
| Worker RSS | ~8 MB | Capacity 8, idle |

---

## Correctness Guarantees

Seven invariants, enforced by design and covered by the integration and chaos test suites:

1. **Acyclicity at parse time** — a cyclic DAG is rejected before scheduling; the error message names the exact cycle path (e.g. `cycle: [a, b, c, a]`).
2. **Topological execution order** — for every edge `u → v`, task `u` reaches a terminal state before `v` transitions out of `none`, unless `v`'s trigger rule permits otherwise (e.g. `always`).
3. **State machine validity** — every transition is validated against an explicit table; invalid transitions are rejected and logged, never silently applied.
4. **At-least-once execution** — every task instance in a completed DAG run has executed at least once; the Reaper detects expired leases and requeues within `reaper_interval + lease_duration`.
5. **Lease exclusivity** — at most one worker holds a valid lease on a task instance at any moment; `Ack` and `ExtendLease` from a non-owner are rejected.
6. **Retry bound** — a task instance is executed at most `max_retries + 1` times before reaching terminal `failed` and being pushed to the DLQ.
7. **Concurrency limits respected** — running + queued tasks never exceed global `parallelism`, per-DAG `max_active_tasks`, or pool slot count; all three are checked atomically in Phase 3.

---

## Quick Start

### Docker Compose

```bash
git clone https://github.com/sanskarpan/dag-scheduler
cd dag-scheduler
docker compose up          # server + 2 workers + UI on :8080
docker compose up --scale worker=8 -d  # scale workers at any time
```

### Write a DAG

Drop a YAML file into `./dags/` — the scheduler picks it up within seconds:

```yaml title="dags/my_pipeline.yaml"
dag_id: my_pipeline
description: "Extract → transform → load"
schedule: "0 2 * * *"      # 2am daily
start_date: "2026-01-01T00:00:00Z"
catchup: false
default_args:
  retries: 3
  retry_delay: "30s"
  retry_backoff: true

tasks:
  - task_id: extract
    operator: http
    config:
      url: "https://api.example.com/export?date={{ ds }}"

  - task_id: transform
    operator: shell
    config:
      command: "python transform.py --date {{ ds }}"
    depends_on: [extract]

  - task_id: load
    operator: shell
    config:
      command: "python load.py --env=prod"
    depends_on: [transform]

  - task_id: notify
    operator: http
    trigger_rule: all_done  # always runs — success or failure
    depends_on: [load]
```

### Trigger a run

```bash
# trigger manually
curl -X POST http://localhost:8080/api/v1/dags/my_pipeline/trigger

# watch live events on the WebSocket
websocat ws://localhost:8080/ws?dag_id=my_pipeline

# validate a DAG without saving
curl -X POST localhost:8080/api/v1/dags/validate --data-binary @dags/my_pipeline.yaml
```

### Build from source

```bash
# frontend
cd frontend && bun install --frozen-lockfile && bun run build && cd ..

# server binary (~30 MB, includes embedded frontend)
go build -trimpath -ldflags="-s -w" -o ./bin/server ./cmd/server

# worker binary (~8 MB)
go build -trimpath -ldflags="-s -w" -o ./bin/worker ./cmd/worker

# run
./bin/server --dag-dir=./dags --db=./data/scheduler.db --executor=local --workers=8
./bin/worker --server=http://localhost:8080 --worker-id=worker-1 --capacity=4
```

---

## Documentation

- [Architecture](architecture.md) — scheduler loop, task queue, Reaper, event bus, correctness
- [API Reference](api.md) — REST endpoints and WebSocket event catalogue
- [Operators](operators.md) — full config reference for all operators
- [Deployment](deployment.md) — Docker Compose, Kubernetes, monitoring
- [Configuration](configuration.md) — every config key with defaults and tuning notes
