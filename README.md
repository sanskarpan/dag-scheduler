<div align="center">

<img src="docs/assets/logo.svg" width="80" alt="DAG Scheduler logo" />

# DAG Scheduler

**A production-grade workflow orchestration engine built in Go — Airflow semantics, zero Python dependency.**

[![CI](https://github.com/sanskarpan/dag-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/sanskarpan/dag-scheduler/actions/workflows/ci.yml)
[![Go 1.26](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Go Reference](https://pkg.go.dev/badge/github.com/sanskarpan/dag-scheduler.svg)](https://pkg.go.dev/github.com/sanskarpan/dag-scheduler)

[**Live Demo**](https://sanskarpan.github.io/dag-scheduler) · [**Docs**](https://sanskarpan.github.io/dag-scheduler) · [**API Reference**](docs/api.md) · [**Architecture**](docs/architecture.md)

<br/>

![DAG Scheduler demo — tasks transitioning from queued to running to success in real time](docs/assets/demo.svg)

</div>

---

DAG Scheduler is a self-contained workflow orchestration engine that speaks **Apache Airflow's semantics** — cron schedules, trigger rules, retries with exponential backoff, sensors, dead-letter queues — without requiring Python, a message broker, or a database server. It ships as two static Go binaries and a React UI.

```bash
docker compose up          # server + 2 workers + UI running in 10 seconds
```

---

## Contents

- [Why](#why)
- [Architecture](#architecture)
- [Features](#features)
- [Quick Start](#quick-start)
- [Writing DAGs](#writing-dags)
- [UI Walkthrough](#ui-walkthrough)
- [Operators](#operators)
- [Trigger Rules](#trigger-rules)
- [API Reference](#api-reference)
- [Configuration](#configuration)
- [Deployment](#deployment)
- [Documentation](#documentation)

---

## Why

| | Apache Airflow | Temporal | **DAG Scheduler** |
|---|---|---|---|
| **Runtime** | Python 3 + Celery/K8s | JVM | Single Go binary |
| **Dependencies** | PostgreSQL + Redis + broker | PostgreSQL + Elasticsearch | SQLite (embedded) |
| **DAG definition** | Python code | Code (Go/Java/TS/Python) | YAML |
| **Hot reload** | Scheduler restart | Deploy | `fsnotify` watch — zero downtime |
| **Distributed workers** | Yes | Yes | Yes (HTTP protocol) |
| **Trigger rules** | 11 rules | Custom | 11 rules (Airflow-matching) |
| **Setup time** | 30–60 min | 30–60 min | **< 2 min** |

**DAG Scheduler is the answer to:** *"I need Airflow semantics for my Go/container environment but I don't want to run Python, Celery, Redis, and a PostgreSQL cluster."*

---

## Architecture

```mermaid
graph TB
    subgraph Browser["Browser (React + React Flow)"]
        UI["DAG Canvas · Grid View · Gantt · Worker Fleet"]
    end

    subgraph Server["API Server (:8080)"]
        REST["REST /api/v1"]
        WS["WebSocket /ws"]
        Sched["Scheduler\n(1s tick)"]
        Reaper["Reaper\n(5s tick)"]
        Registry["DAG Registry\n(fsnotify)"]
        Queue["Task Queue\n(priority heap + leases)"]
        Store[("SQLite\nMetadata Store")]
        Bus["Event Bus"]
    end

    subgraph Workers["Workers (local goroutines or remote processes)"]
        W1["Worker 1"]
        W2["Worker 2"]
        W3["Worker N"]
    end

    UI -- REST/WebSocket --> Server
    REST --> Registry
    REST --> Store
    Sched --> Registry
    Sched --> Store
    Sched --> Queue
    Sched --> Bus
    Reaper --> Queue
    Reaper --> Store
    Registry -- "hot reload" --> Sched
    Queue --> W1
    Queue --> W2
    Queue --> W3
    W1 -- "heartbeat / complete" --> REST
    W2 -- "heartbeat / complete" --> REST
    W3 -- "heartbeat / complete" --> REST
    Bus -- events --> WS
    WS -- "live updates" --> UI
```

**Data flow for one task execution:**

```
YAML file parsed → DAGRegistry → Scheduler creates DagRun (cron/manual)
  → TaskInstances created (state=none)
  → Trigger rules evaluated each tick → state=scheduled
  → Concurrency limits checked → state=queued → TaskQueue
  → Worker claims task (lease) → state=running → Operator.Execute()
  → Result reported → state=success|failed|up_for_retry
  → Reaper detects zombie tasks (lease expired) → requeue
  → DagRun finalized when all TIs terminal → EventBus → WebSocket → UI
```

---

## Features

### Scheduler
- **Cron + interval scheduling** — `"0 2 * * *"`, `"@daily"`, `"@hourly"`
- **Backfill / catchup** — create all missed runs since `start_date` automatically
- **`max_active_runs`** — cap concurrent DAG runs per DAG
- **`depends_on_past`** — block a task until the same task in the previous run succeeded
- **Priority scheduling** — higher-priority tasks claim worker slots first

### Execution
- **Local executor** — goroutine pool, zero config, in-process
- **Remote executor** — separate worker processes/containers, HTTP protocol
- **Worker heartbeats** — liveness tracking, configurable timeout
- **Zombie reaper** — detects crashed workers, requeues their tasks
- **At-least-once delivery** — lease system ensures no task is silently dropped

### Fault Tolerance
- **Exponential backoff with full jitter** — `base * 2^(attempt-1)` with random jitter (AWS-recommended)
- **Per-task retry limits** — override at task or DAG level
- **Execution timeouts** — task-level timeout forces `failed` state
- **Dead letter queue** — tasks exceeding max retries quarantined and replayable

### DAG Modeling
- **Cycle detection** — Kahn's algorithm + DFS back-edge reports exact cycle path
- **11 trigger rules** — Airflow-matching: `all_success`, `all_done`, `none_failed`, `one_success`, and more
- **Branch operator** — conditional execution, skip propagation
- **Sensor operator** — `poke` mode (holds slot) and `reschedule` mode (releases slot between pokes)
- **XCom** — typed cross-task data passing, 48KB limit per value, scoped to `(dag_run, task_id)`

### Observability
- **WebSocket event stream** — 30+ event types, `?dag_id=` filter
- **SSE log streaming** — `GET /tasks/:key/logs?follow=true`
- **Gantt chart** — task timings, queued vs. running duration, critical path
- **Trigger rule trace** — exact upstream counts + decision explanation per task
- **Worker fleet view** — capacity, heartbeat freshness, active tasks per worker

---

## Quick Start

### Option 1: Docker Compose (recommended)

```bash
git clone https://github.com/sanskarpan/dag-scheduler.git
cd dag-scheduler
docker compose up
```

- UI: [http://localhost:8080](http://localhost:8080)
- API: [http://localhost:8080/api/v1](http://localhost:8080/api/v1)
- WebSocket: `ws://localhost:8080/ws`

Two workers start automatically. Scale workers with:

```bash
docker compose up --scale worker=5
```

### Option 2: Build from source

**Requirements:** Go 1.26+, Bun 1.2+

```bash
git clone https://github.com/sanskarpan/dag-scheduler.git
cd dag-scheduler

# Build server + worker binaries
go build -o ./bin/server ./cmd/server
go build -o ./bin/worker ./cmd/worker

# Build and embed the React frontend
cd frontend && bun install && bun run build && cd ..

# Run the server (serves API + built frontend)
./bin/server --dag-dir=./dags --port=8080

# In a separate terminal: start a worker
./bin/worker --server=http://localhost:8080 --worker-id=w1 --capacity=4
```

### Option 3: Go binary (local executor, no separate worker process)

```bash
go run ./cmd/server --dag-dir=./dags --executor=local --workers=8
```

The local executor runs tasks as goroutines inside the server process — no worker binary needed.

---

## Writing DAGs

Drop a YAML file in the `--dag-dir` directory. The scheduler hot-reloads it within seconds.

```yaml
# dags/etl_pipeline.yaml
dag_id: etl_pipeline
description: "Daily ETL: extract, transform, load, notify"
schedule: "0 2 * * *"
start_date: "2026-01-01T00:00:00Z"
catchup: true
max_active_runs: 3
default_args:
  retries: 3
  retry_delay: "30s"
  retry_backoff: true
  retry_backoff_max: "10m"
  execution_timeout: "15m"

tasks:
  - task_id: extract_users
    operator: http
    config:
      url: "https://api.example.com/users"
      method: GET

  - task_id: extract_orders
    operator: http
    config:
      url: "https://api.example.com/orders"

  - task_id: transform
    operator: shell
    config:
      command: "python transform.py --date {{ ds }}"
    depends_on: [extract_users, extract_orders]
    trigger_rule: all_success

  - task_id: quality_check
    operator: python
    config:
      script: "scripts/validate.py"
    depends_on: [transform]

  - task_id: branch_on_quality
    operator: branch
    config:
      condition: "{{ xcom('quality_check', 'pass_rate') }} > 0.95"
      if_true: "load_production"
      if_false: "load_quarantine"
    depends_on: [quality_check]

  - task_id: load_production
    operator: shell
    config:
      command: "python load.py --target=prod"
    depends_on: [branch_on_quality]

  - task_id: load_quarantine
    operator: shell
    config:
      command: "python load.py --target=quarantine"
    depends_on: [branch_on_quality]

  - task_id: notify
    operator: http
    config:
      url: "https://hooks.slack.com/..."
      method: POST
    depends_on: [load_production, load_quarantine]
    trigger_rule: none_failed_min_one_success

  - task_id: cleanup
    operator: shell
    config:
      command: "rm -rf /tmp/staging/*"
    depends_on: [notify]
    trigger_rule: all_done
```

**Template variables** available in `config` values:

| Variable | Example | Description |
|---|---|---|
| `{{ ds }}` | `2026-01-15` | Logical date (YYYY-MM-DD) |
| `{{ ds_nodash }}` | `20260115` | Logical date without dashes |
| `{{ run_id }}` | `scheduled__2026-01-15T...` | Run identifier |
| `{{ dag_id }}` | `etl_pipeline` | DAG identifier |
| `{{ task_id }}` | `transform` | Task identifier |
| `{{ xcom('task', 'key') }}` | `0.97` | Cross-task data from upstream |

**Validate a DAG** without saving:

```bash
curl -X POST http://localhost:8080/api/v1/dags/validate \
  -H "Content-Type: application/x-yaml" \
  --data-binary @dags/etl_pipeline.yaml
```

---

## UI Walkthrough

### DAG Canvas

The centerpiece: an interactive React Flow graph with live state updates over WebSocket. Task nodes change color in real-time as the run progresses.

![DAG Canvas showing a running ETL pipeline with colored task nodes](docs/assets/dag-canvas.svg)

**Node state colors:**

| Color | State | Meaning |
|---|---|---|
| Sky blue | `scheduled` | Dependencies satisfied, awaiting slot |
| Indigo | `queued` | In queue, awaiting worker |
| Emerald (pulsing) | `running` | Claimed by worker, executing |
| Green | `success` | Completed successfully |
| Red | `failed` | Failed, retries exhausted |
| Orange | `upstream_failed` | Trigger rule unsatisfiable |
| Pink | `skipped` | Branch not taken |
| Amber | `up_for_retry` | Failed, retry pending |

### Run History Grid

Airflow's grid view — X-axis is DAG runs, Y-axis is task IDs. Each cell shows state at a glance. Click any cell to open the task detail drawer.

![Run history grid showing task states across multiple runs](docs/assets/run-grid.svg)

### Task Detail Drawer

Click any task node or grid cell. Shows timings, retry history, trigger rule trace, XCom values, and upstream/downstream states.

```
trigger_rule: all_success
upstream: extract_users=success, extract_orders=failed
counts: {total:2, success:1, failed:1, done:2}
decision: UPSTREAM_FAILED  ← failed > 0 makes all_success unsatisfiable
```

### Gantt Chart

D3-powered timeline: queued duration (light bar) + running duration (solid bar), colored by final state. Reveals scheduling gaps — time between "dependencies met" and "worker claimed."

![Gantt chart showing task execution timelines](docs/assets/gantt.svg)

### Worker Fleet

Card grid of all registered workers with capacity bars, heartbeat freshness, and active task list. **Kill Worker** button simulates a crash — watch the Reaper detect the zombie and requeue the task.

![Worker fleet showing 3 workers with capacity and heartbeat status](docs/assets/worker-fleet.svg)

### Scenario Runner

12 built-in demo scenarios that showcase different scheduler behaviors:

| Scenario | Demonstrates |
|---|---|
| `simple_linear` | A → B → C, baseline behavior |
| `fan_out_fan_in` | Parallelism — 1 → 4 tasks → 1 join |
| `retry_storm` | 3 failures → exponential backoff → success |
| `upstream_failure` | Failure propagation + `all_done` cleanup |
| `branch_skip` | Branch operator + skip propagation |
| `trigger_rules` | All 11 trigger rules side-by-side |
| `worker_crash` | Kill a worker → Reaper requeues → task completes |
| `pool_contention` | 10 tasks, 3-slot pool — queuing behavior |
| `sensor_wait` | Reschedule-mode sensor, slot release between pokes |
| `backfill` | 7 historical runs created and executed |
| `cycle_detection` | Invalid DAG rejected with exact cycle path |
| `dead_letter` | Task exhausts retries → DLQ → manual replay |

---

## Operators

| Operator | Config Keys | Behavior |
|---|---|---|
| `shell` | `command` | Runs shell command; template-expanded; exit 0 = success; stdout/stderr streamed to logs |
| `http` | `url`, `method`, `headers`, `body`, `timeout` | HTTP request; 2xx = success; response body pushed to XCom |
| `python` | `script` or `code`, `requirements` | Executes Python via subprocess; JSON printed to stdout pushed to XCom |
| `sensor` | `type` (`file`/`http`/`xcom`), `poke_interval`, `timeout`, `mode` | Polls condition; `poke` holds worker slot, `reschedule` releases between pokes |
| `branch` | `condition`, `if_true`, `if_false` | Evaluates condition; returns one task_id; other downstream branches → `skipped` |
| `noop` | — | Immediate success; used as join/fan-in nodes and DAG anchors |

**Sensor modes:**

```yaml
# reschedule mode: releases worker slot between pokes (preferred for long waits)
- task_id: wait_for_file
  operator: sensor
  config:
    type: file
    path: "/data/daily_feed.csv"
    poke_interval: "30s"
    timeout: "4h"
    mode: reschedule    # worker slot freed between pokes

# poke mode: holds worker slot (use for short waits only)
    mode: poke
```

---

## Trigger Rules

Evaluated on every scheduler tick for every non-terminal task instance. Upstream counts (success, failed, skipped, done) determine the decision.

| Rule | Runs when | Skips when | Fails when |
|---|---|---|---|
| `all_success` *(default)* | all upstream succeeded | any upstream skipped | any upstream failed |
| `all_failed` | all upstream failed | any succeeded | — |
| `all_done` | all upstream terminal | — | — |
| `all_done_min_one_success` | all done & ≥1 succeeded | all done, none succeeded | — |
| `one_success` | ≥1 upstream succeeded | all done, none succeeded | — |
| `one_failed` | ≥1 upstream failed | all done, none failed | — |
| `one_done` | ≥1 upstream terminal | — | — |
| `none_failed` | all done, none failed | — | any upstream failed |
| `none_failed_min_one_success` | all done, none failed, ≥1 succeeded | all done, none succeeded | any failed |
| `none_skipped` | all done, none skipped | any upstream skipped | — |
| `always` | immediately (no deps required) | — | — |

---

## API Reference

Base URL: `http://localhost:8080/api/v1`

### DAGs

```
GET    /dags                          List all DAGs
GET    /dags/:dagId                   DAG detail (tasks, schedule, config)
GET    /dags/:dagId/graph             Graph for React Flow: {nodes, edges}
POST   /dags/:dagId/trigger           Manually trigger a run  {"conf": {}}
POST   /dags/:dagId/pause             Pause scheduling
POST   /dags/:dagId/unpause           Resume scheduling
POST   /dags/validate                 Validate YAML (no save); returns cycle errors
POST   /dags/reload                   Re-scan DAG directory
```

### Runs

```
GET    /dags/:dagId/runs              Run history   ?limit=50
GET    /dags/:dagId/runs/:runId       Run + all task instance states
POST   /dags/:dagId/runs/:runId/clear Clear task states → re-run
DELETE /dags/:dagId/runs/:runId       Delete run
POST   /dags/:dagId/backfill          Backfill  {"start_date": "...", "end_date": "..."}
```

### Task Instances

```
GET    /dags/:dagId/runs/:runId/tasks/:taskId        TI detail
GET    /dags/:dagId/runs/:runId/tasks/:taskId/logs   Logs  ?follow=true (SSE)
POST   /dags/:dagId/runs/:runId/tasks/:taskId/clear  Reset to NONE
POST   /dags/:dagId/runs/:runId/tasks/:taskId/mark   Force state  {"state": "success"}
GET    /dags/:dagId/runs/:runId/xcom                 All XCom entries for run
```

### Workers

```
POST   /workers/register              Register  {"worker_id": "w1", "capacity": 4}
POST   /workers/:id/heartbeat         Heartbeat {"active_tasks": 2}
POST   /workers/:id/drain             Stop accepting new tasks
DELETE /workers/:id                   Deregister
GET    /workers                       List workers + state
POST   /tasks/claim                   Claim next task  {"worker_id": "w1"}
POST   /tasks/:key/heartbeat          Extend lease during execution
POST   /tasks/:key/complete           Report result  {"state": "success", "xcom": {}}
```

### Admin

```
GET    /pools                         Pool slots: total/used/queued
POST   /pools                         Create pool  {"name": "gpu", "slots": 2}
GET    /deadletter                     Dead letter queue
POST   /deadletter/:key/replay         Re-enqueue dead-lettered task
GET    /metrics                        Scheduler metrics
GET    /scenarios                      List demo scenarios
POST   /scenarios/:name/run            Run demo scenario
```

**WebSocket:** `ws://localhost:8080/ws` — all events; filter with `?dag_id=etl_pipeline`

<details>
<summary>WebSocket event types (30+)</summary>

| Event | Payload |
|---|---|
| `scheduler_tick` | `duration_ms`, `active_runs` |
| `dag_run_created` | `dag_id`, `run_id`, `logical_date` |
| `dag_run_success` / `dag_run_failed` | `dag_id`, `run_id` |
| `task_scheduled` / `task_queued` / `task_claimed` | `task`, `worker` |
| `task_started` / `task_success` / `task_failed` | `task`, `duration_ms` |
| `task_retry` | `task`, `attempt`, `next_retry_at` |
| `task_log` | `task`, `line` |
| `trigger_evaluated` | `task`, `rule`, `counts`, `decision` |
| `worker_registered` / `worker_heartbeat` / `worker_offline` | `worker_id` |
| `zombie_detected` | `task`, `worker`, `lease_expired_at` |
| `dead_letter_push` | `task`, `reason` |
| `pool_slot_acquired` / `pool_exhausted` | `pool`, `used`, `total` |
| `xcom_push` | `task`, `key`, `value` |
| `sensor_poke` / `sensor_reschedule` | `task`, `next_poke_at` |

</details>

---

## Configuration

`config.yaml` (or pass flags to the binary):

```yaml
scheduler:
  interval: "1s"            # tick frequency
  parallelism: 32           # global max concurrent tasks
  max_tis_per_query: 512    # candidates evaluated per tick
  dag_dir: "./dags"
  dag_reload_interval: "30s"

executor:
  type: "local"             # local | remote
  local_workers: 8          # goroutines (local mode)
  lease_duration: "60s"     # task lease before considered zombie
  heartbeat_interval: "10s" # worker → server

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
  type: "sqlite"            # memory | sqlite
  path: "./data/scheduler.db"

xcom:
  max_value_bytes: 49152    # 48KB

gateway:
  port: 8080
  ws_buffer: 1024
  cors_origins: ["http://localhost:5173"]
```

**CLI flags (override config):**

| Flag | Default | Description |
|---|---|---|
| `--port` | `8080` | HTTP port |
| `--dag-dir` | `./dags` | DAG YAML directory |
| `--db` | `./data/scheduler.db` | SQLite path |
| `--executor` | `local` | `local` or `remote` |
| `--workers` | `8` | Local worker goroutines |
| `--log-format` | `text` | `text` or `json` |
| `--server` | — | Worker only: server URL |
| `--worker-id` | — | Worker only: unique ID |
| `--capacity` | `4` | Worker only: max concurrent tasks |

---

## Deployment

### Single binary (local executor)

```bash
./bin/server \
  --dag-dir=/etc/dags \
  --db=/var/lib/scheduler/scheduler.db \
  --executor=local \
  --workers=16 \
  --port=8080
```

### Docker Compose (server + remote workers)

```bash
# Scale to 5 workers
docker compose up --scale worker=5 -d

# Rolling worker update (drain in-flight tasks first)
docker compose exec worker-1 /worker --drain
docker compose up -d worker
```

### Kubernetes

```yaml
# server Deployment
apiVersion: apps/v1
kind: Deployment
metadata:
  name: dag-scheduler-server
spec:
  replicas: 1                    # scheduler is single-leader
  selector:
    matchLabels:
      app: dag-scheduler-server
  template:
    spec:
      containers:
        - name: server
          image: ghcr.io/sanskarpan/dag-scheduler:server
          args:
            - --dag-dir=/dags
            - --db=/data/scheduler.db
            - --executor=remote
            - --port=8080
          volumeMounts:
            - name: dags
              mountPath: /dags
              readOnly: true
            - name: data
              mountPath: /data
      volumes:
        - name: dags
          configMap:
            name: dag-definitions
        - name: data
          persistentVolumeClaim:
            claimName: scheduler-data
---
# worker Deployment (scale freely)
apiVersion: apps/v1
kind: Deployment
metadata:
  name: dag-scheduler-worker
spec:
  replicas: 4
  template:
    spec:
      containers:
        - name: worker
          image: ghcr.io/sanskarpan/dag-scheduler:worker
          args:
            - --server=http://dag-scheduler-server:8080
            - --capacity=8
```

### Environment variables

| Variable | Description |
|---|---|
| `SCHEDULER_API_KEY` | Shared secret for worker authentication |
| `SCHEDULER_LOG_FORMAT` | `text` or `json` |
| `SCHEDULER_DAG_DIR` | Override DAG directory |
| `SCHEDULER_DB_PATH` | Override SQLite path |

---

## Correctness Properties

1. **Acyclicity enforced at parse time** — cyclic DAGs are rejected before ever scheduling; the error names the exact cycle path
2. **Topological execution order** — for every edge `u → v`, task `u` reaches terminal state before `v` transitions out of `NONE`
3. **State machine validity** — every transition is validated against an explicit table; invalid transitions are rejected and logged
4. **At-least-once execution** — a worker crash never silently drops a task; the Reaper requeues it
5. **Lease exclusivity** — at most one worker holds a valid lease on a task instance at a time
6. **Retry bound** — a task executes at most `max_retries + 1` times before entering the dead letter queue
7. **Concurrency limits** — running+queued tasks never exceed global `parallelism`, per-DAG `max_active_tasks`, or pool slot count

---

## Performance

| Metric | Target |
|---|---|
| Scheduler tick (100 DAGs, 1000 tasks) | < 100ms p99 |
| Task queue claim latency | < 5ms |
| DAG parse + validate (50-task DAG) | < 10ms |
| Cycle detection (1000-node graph) | < 5ms |
| Task throughput (noop tasks, local executor) | > 500 tasks/s |
| WebSocket event → UI update | < 50ms |
| React Flow render (200-node DAG) | < 16ms per frame |

---

## Documentation

| Document | Description |
|---|---|
| [Architecture](docs/architecture.md) | Deep-dive: scheduler loop, task queue, reaper, event bus |
| [API Reference](docs/api.md) | Full REST + WebSocket API with request/response schemas |
| [Operators](docs/operators.md) | Configuration reference for all 6 operators |
| [Deployment](docs/deployment.md) | Docker, Kubernetes, bare-metal, monitoring |
| [Configuration](docs/configuration.md) | All config keys with defaults and descriptions |

---

## Development

```bash
# Run all tests with race detector
make test-race

# Lint
make lint

# Dev server (hot-reload)
make run

# Frontend dev (Vite HMR)
make frontend-dev

# Run a specific test package
go test ./test/integration/... -v -race
```

**Test packages:**

| Package | Coverage |
|---|---|
| `test/unit` | DAG graph algorithms, trigger rules, retry logic, queue, fsnotify reload |
| `test/integration` | Full scheduler loop with in-memory store |
| `test/api` | REST endpoint correctness |
| `test/chaos` | Transient errors, race conditions, concurrent runs |
| `test/perf` | Benchmarks: parse, schedule tick, queue throughput |

---

## License

MIT — see [LICENSE](LICENSE).

---

<div align="center">
Built with Go · React · React Flow · SQLite · <a href="https://github.com/sanskarpan/dag-scheduler">github.com/sanskarpan/dag-scheduler</a>
</div>
