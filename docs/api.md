# API Reference

Base URL: `http://localhost:8080/api/v1`

All request bodies are JSON. All responses are JSON unless noted.

---

## DAGs

### List DAGs

```
GET /dags
```

**Response:**
```json
[
  {
    "DagID": "etl_pipeline",
    "Description": "Daily ETL: extract, transform, load, notify",
    "Schedule": "0 2 * * *",
    "StartDate": "2026-01-01T00:00:00Z",
    "Paused": false,
    "Tags": ["etl", "daily"],
    "MaxActiveRuns": 3,
    "TaskCount": 9,
    "LastRun": {
      "RunID": "scheduled__2026-01-14T02:00:00Z",
      "State": "success",
      "LogicalDate": "2026-01-14T00:00:00Z"
    }
  }
]
```

---

### Get DAG

```
GET /dags/:dagId
```

Returns the DAG definition: schedule, all task definitions, edges, default args.

---

### Get DAG Graph

```
GET /dags/:dagId/graph?run_id=scheduled__2026-01-14T02:00:00Z
```

Returns nodes and edges for React Flow, with current task instance states if `run_id` is provided.

**Response:**
```json
{
  "nodes": [
    {
      "id": "extract_users",
      "data": {
        "taskId": "extract_users",
        "state": "success",
        "operator": "http",
        "tryNumber": 0,
        "maxRetries": 3,
        "duration": 1234,
        "triggerRule": "all_success"
      },
      "position": {"x": 0, "y": 0}
    }
  ],
  "edges": [
    {"id": "extract_users->transform", "source": "extract_users", "target": "transform"}
  ]
}
```

---

### Trigger Run

```
POST /dags/:dagId/trigger
Content-Type: application/json

{"conf": {"param": "value"}}
```

**Response:** `201 Created`
```json
{"RunID": "manual__2026-01-15T10:30:00Z", "DagID": "etl_pipeline", "State": "running"}
```

---

### Pause / Unpause

```
POST /dags/:dagId/pause
POST /dags/:dagId/unpause
```

A paused DAG does not create new scheduled runs. In-progress runs continue.

---

### Validate DAG

```
POST /dags/validate
Content-Type: application/x-yaml

dag_id: my_dag
schedule: "0 * * * *"
start_date: "2026-01-01T00:00:00Z"
tasks:
  - task_id: a
    operator: shell
    config: {command: "echo hello"}
```

**Success:** `200 OK`
```json
{"valid": true, "dag_id": "my_dag", "task_count": 1}
```

**Failure:** `400 Bad Request`
```json
{"valid": false, "error": "dag contains a cycle: [a, b, c, a]"}
```

---

### Reload DAGs

```
POST /dags/reload
```

Triggers an immediate re-scan of the DAG directory. Normally done automatically by `fsnotify`.

---

## Runs

### List Runs

```
GET /dags/:dagId/runs?limit=50
```

**Response:**
```json
[
  {
    "RunID": "scheduled__2026-01-15T02:00:00Z",
    "DagID": "etl_pipeline",
    "LogicalDate": "2026-01-15T00:00:00Z",
    "State": "success",
    "RunType": "scheduled",
    "StartedAt": "2026-01-15T02:00:01Z",
    "EndedAt": "2026-01-15T02:04:33Z"
  }
]
```

---

### Get Run

```
GET /dags/:dagId/runs/:runId
```

Returns the run plus all task instance states:

```json
{
  "RunID": "scheduled__2026-01-15T02:00:00Z",
  "State": "success",
  "tasks": [
    {
      "TaskID": "extract_users",
      "State": "success",
      "TryNumber": 0,
      "StartedAt": "2026-01-15T02:00:02Z",
      "EndedAt": "2026-01-15T02:00:05Z",
      "WorkerID": "local-worker-2"
    }
  ]
}
```

---

### Clear Run

```
POST /dags/:dagId/runs/:runId/clear
```

Resets all task instances to `none`, allowing the run to be re-executed from scratch.

---

### Delete Run

```
DELETE /dags/:dagId/runs/:runId
```

Removes the run and all its task instances from the metadata store.

---

### Backfill

```
POST /dags/:dagId/backfill
Content-Type: application/json

{
  "start_date": "2026-01-01T00:00:00Z",
  "end_date": "2026-01-10T00:00:00Z"
}
```

Creates runs for all schedule intervals in `[start_date, end_date)`. Respects `max_active_runs`.

---

## Task Instances

### Get Task Instance

```
GET /dags/:dagId/runs/:runId/tasks/:taskId
```

**Response:**
```json
{
  "TaskID": "transform",
  "State": "up_for_retry",
  "TryNumber": 2,
  "MaxRetries": 3,
  "Operator": "shell",
  "Pool": "default",
  "Priority": 0,
  "LogicalDate": "2026-01-15T00:00:00Z",
  "QueuedAt": "2026-01-15T02:00:10Z",
  "StartedAt": "2026-01-15T02:00:11Z",
  "EndedAt": "2026-01-15T02:00:14Z",
  "NextRetryAt": "2026-01-15T02:01:14Z",
  "WorkerID": "local-worker-1",
  "Reason": "exit status 1",
  "Duration": 3000000000
}
```

---

### Get Logs

```
GET /dags/:dagId/runs/:runId/tasks/:taskId/logs
GET /dags/:dagId/runs/:runId/tasks/:taskId/logs?follow=true
```

Without `?follow=true`: returns all accumulated log lines as JSON array.

With `?follow=true`: SSE stream (`text/event-stream`). Each event is one log line. Closes when the task reaches a terminal state.

---

### Clear Task

```
POST /dags/:dagId/runs/:runId/tasks/:taskId/clear
```

Resets the task to `none`. The scheduler will re-evaluate it on the next tick.

---

### Mark Task State

```
POST /dags/:dagId/runs/:runId/tasks/:taskId/mark
Content-Type: application/json

{"state": "success"}
```

Forces a task to a specific terminal state. Valid values: `success`, `failed`, `skipped`.

---

### Get XCom

```
GET /dags/:dagId/runs/:runId/xcom
```

Returns all XCom entries pushed during the run:

```json
[
  {
    "TaskID": "quality_check",
    "Key": "pass_rate",
    "Value": 0.97,
    "Timestamp": "2026-01-15T02:03:21Z"
  }
]
```

---

## Workers

### Register

```
POST /workers/register
Content-Type: application/json

{
  "worker_id": "worker-prod-1",
  "hostname": "worker-host-a",
  "capacity": 8,
  "tags": ["gpu", "high-memory"]
}
```

**Response:** `200 OK`

---

### Heartbeat

```
POST /workers/:id/heartbeat
Content-Type: application/json

{"active_tasks": 3}
```

Must be called at least once per `worker_heartbeat_timeout` (default 30s) or the worker is marked offline.

---

### Drain

```
POST /workers/:id/drain
```

Sets the worker to `draining` state. No new tasks will be dispatched. Existing tasks continue.

---

### Deregister

```
DELETE /workers/:id
```

---

### List Workers

```
GET /workers
```

**Response:**
```json
[
  {
    "WorkerID": "worker-prod-1",
    "Hostname": "worker-host-a",
    "Capacity": 8,
    "ActiveTasks": 3,
    "State": "online",
    "LastHeartbeat": "2026-01-15T10:30:55Z",
    "Tags": ["gpu"]
  }
]
```

---

### Claim Task

```
POST /tasks/claim
Content-Type: application/json

{"worker_id": "worker-prod-1"}
```

**Response:** `200 OK` with task payload, or `204 No Content` if nothing is ready.

```json
{
  "TIKey": {
    "DagID": "etl_pipeline",
    "RunID": "scheduled__2026-01-15T02:00:00Z",
    "TaskID": "transform",
    "TryNumber": 1
  },
  "Operator": "shell",
  "Config": {"command": "python transform.py --date 2026-01-15"},
  "LeaseUntil": "2026-01-15T10:32:00Z"
}
```

---

### Task Heartbeat

```
POST /tasks/:key/heartbeat
```

Extends the task's lease. The key format is `dagID/runID/taskID/tryNumber` (URL-encoded if it contains slashes).

---

### Complete Task

```
POST /tasks/:key/complete
Content-Type: application/json

{
  "state": "success",
  "xcom": {"result_count": 4821},
  "logs": ["Processing 4821 records...", "Done."]
}
```

---

## Pools and Admin

### List Pools

```
GET /pools
```

```json
[
  {"Name": "default", "Slots": 16, "Used": 4, "Queued": 2},
  {"Name": "heavy_compute", "Slots": 4, "Used": 4, "Queued": 6}
]
```

---

### Create or Update Pool

```
POST /pools
Content-Type: application/json

{"name": "gpu", "slots": 2}
```

---

### Dead Letter Queue

```
GET /deadletter
```

```json
[
  {
    "TIKey": {"DagID": "etl_pipeline", "RunID": "...", "TaskID": "transform", "TryNumber": 3},
    "Reason": "exit status 1 — retries exhausted",
    "PushedAt": "2026-01-15T02:05:00Z"
  }
]
```

---

### Replay Dead Letter

```
POST /deadletter/:key/replay
```

Requeues the task for a fresh execution attempt, resetting try count.

---

### Metrics

```
GET /metrics
```

```json
{
  "scheduler_tick_ms_p50": 12,
  "scheduler_tick_ms_p99": 67,
  "queue_pending": 4,
  "queue_in_flight": 8,
  "tasks_per_minute": 142,
  "success_rate_last_100": 0.97,
  "active_workers": 3,
  "total_capacity": 24,
  "zombie_detections": 1,
  "dead_letter_size": 0
}
```

---

## WebSocket

**Endpoint:** `ws://localhost:8080/ws`

**Optional filter:** `ws://localhost:8080/ws?dag_id=etl_pipeline`

Each message is a JSON object:

```json
{
  "type": "task_started",
  "timestamp": "2026-01-15T10:30:12.445Z",
  "extra": {
    "task": "etl_pipeline/scheduled__2026-01-15T02:00:00Z/transform/1",
    "worker": "local-worker-2"
  }
}
```

**Event types:**

| Event | Extra fields |
|---|---|
| `scheduler_tick` | `duration_ms`, `active_runs` |
| `dag_run_created` | `dag_id`, `run_id`, `logical_date` |
| `dag_run_success` | `dag_id`, `run_id` |
| `dag_run_failed` | `dag_id`, `run_id` |
| `dag_parsed` | `dag_id` |
| `dag_parse_error` | `dag_id`, `err` |
| `task_scheduled` | `task`, `run_id` |
| `task_queued` | `task` |
| `task_claimed` | `task`, `worker`, `lease_until` |
| `task_started` | `task`, `worker` |
| `task_success` | `task`, `duration_ms` |
| `task_failed` | `task`, `reason` |
| `task_skipped` | `task`, `reason` |
| `task_upstream_failed` | `task` |
| `task_retry` | `task`, `attempt`, `next_retry_at` |
| `task_timeout` | `task` |
| `task_log` | `task`, `line` |
| `trigger_evaluated` | `task`, `rule`, `counts`, `decision` |
| `worker_registered` | `worker_id`, `capacity` |
| `worker_heartbeat` | `worker_id`, `active_tasks` |
| `worker_offline` | `worker_id`, `last_heartbeat` |
| `zombie_detected` | `task`, `worker`, `lease_expired_at` |
| `dead_letter_push` | `task`, `reason` |
| `pool_slot_acquired` | `pool`, `used`, `total` |
| `pool_exhausted` | `pool` |
| `xcom_push` | `task`, `key` |
| `sensor_poke` | `task` |
| `sensor_reschedule` | `task`, `next_poke_at` |
