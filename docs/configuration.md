# Configuration Reference

Configuration is loaded from `config.yaml` at startup. All values can be overridden with CLI flags or environment variables.

---

## Scheduler

```yaml
scheduler:
  interval: "1s"
  parallelism: 32
  max_tis_per_query: 512
  dag_dir: "./dags"
  dag_reload_interval: "30s"
```

| Key | Default | Description |
|---|---|---|
| `interval` | `1s` | Scheduler tick frequency. Lower values increase responsiveness but also store query load. |
| `parallelism` | `32` | Global maximum concurrent running + queued tasks. |
| `max_tis_per_query` | `512` | Maximum task instances fetched per tick for enqueuing. Caps memory per tick. |
| `dag_dir` | `./dags` | Directory to watch for YAML DAG files. |
| `dag_reload_interval` | `30s` | Fallback DAG scan interval (fsnotify handles most cases immediately). |

**Tuning `parallelism`:** Set to the total task slots across all workers. A value much larger than total worker capacity results in many queued tasks that cannot run, masking scheduling errors.

**Tuning `max_tis_per_query`:** At 1000+ scheduled tasks per tick, increase this value. Fetching fewer candidates can cause starvation for lower-priority tasks.

---

## Executor

```yaml
executor:
  type: "local"
  local_workers: 8
  lease_duration: "60s"
  heartbeat_interval: "10s"
```

| Key | Default | Description |
|---|---|---|
| `type` | `local` | `local` runs tasks as goroutines in the server process. `remote` expects external worker processes. |
| `local_workers` | `8` | Number of goroutines in the local worker pool. Ignored when `type: remote`. |
| `lease_duration` | `60s` | Task lease duration. Workers must heartbeat or complete within this window. |
| `heartbeat_interval` | `10s` | How often workers send heartbeats. Should be well below `lease_duration`. |

**Rule of thumb:** `heartbeat_interval * 3 < lease_duration`. If a heartbeat is delayed (network hiccup), the lease should not expire before the next retry arrives.

---

## Reaper

```yaml
reaper:
  interval: "5s"
  worker_heartbeat_timeout: "30s"
  queued_task_timeout: "5m"
```

| Key | Default | Description |
|---|---|---|
| `interval` | `5s` | How often the Reaper scans for expired leases and dead workers. |
| `worker_heartbeat_timeout` | `30s` | A worker not seen for this long is marked offline. |
| `queued_task_timeout` | `5m` | A task stuck in `queued` state for this long is moved to `up_for_retry`. |

**Note:** A task's actual detection latency for a crashed worker is up to `reaper_interval + lease_duration`. With defaults (5s + 60s), expect requeue within ~65 seconds of a worker crash.

---

## Retry

```yaml
retry:
  default_retries: 3
  default_delay: "30s"
  default_backoff: true
  default_backoff_max: "10m"
```

| Key | Default | Description |
|---|---|---|
| `default_retries` | `3` | Default `max_retries` applied to tasks that don't override it. |
| `default_delay` | `30s` | Base retry delay. With backoff, first retry waits `30s`, second `~60s`, third `~120s`. |
| `default_backoff` | `true` | Enable exponential backoff with full jitter. |
| `default_backoff_max` | `10m` | Maximum delay cap regardless of attempt number. |

These are DAG-level defaults. Individual tasks can override via `retries`, `retry_delay`, `retry_backoff`, and `retry_backoff_max` fields.

**Backoff formula:** `delay = rand(0, min(base * 2^(attempt-1), max))` with a floor at 10% of the computed cap to prevent instant retries.

---

## Pools

```yaml
pools:
  default: 16
  heavy_compute: 4
  api_calls: 8
```

Each key is a pool name; the value is the total slot count. Tasks reference a pool with the `pool` field (defaults to `default`).

Pools cap concurrent tasks of a certain type regardless of global parallelism. Use them to:
- Limit calls to an external API (to avoid rate limiting)
- Limit tasks that consume large amounts of memory or GPU
- Create priority lanes (fewer slots = fewer concurrent runs = natural backpressure)

---

## Store

```yaml
store:
  type: "sqlite"
  path: "./data/scheduler.db"
```

| Key | Default | Description |
|---|---|---|
| `type` | `sqlite` | `sqlite` for persistent storage, `memory` for tests or ephemeral use. |
| `path` | `./data/scheduler.db` | SQLite file path. Created automatically if absent. |

The SQLite implementation uses `modernc.org/sqlite` (pure Go, no CGo). WAL mode is enabled for concurrent read performance.

**`memory` store:** All state is lost on restart. Suitable for tests and demos only.

---

## XCom

```yaml
xcom:
  max_value_bytes: 49152
```

| Key | Default | Description |
|---|---|---|
| `max_value_bytes` | `49152` | Maximum byte size per XCom value (48KB, matching Airflow's default). Pushes exceeding this size fail with an error. |

XCom is intended for small metadata (counts, keys, flags, small JSON blobs). For large data, write to object storage and push the path as an XCom value.

---

## Gateway

```yaml
gateway:
  port: 8080
  ws_buffer: 1024
  cors_origins:
    - "http://localhost:5173"
```

| Key | Default | Description |
|---|---|---|
| `port` | `8080` | HTTP server port. |
| `ws_buffer` | `1024` | WebSocket event buffer per client. A slow client that fills this buffer stops receiving events (advisory only — scheduler is unaffected). |
| `cors_origins` | `[]` | Allowed CORS origins. In production, set to your UI's domain. `*` allows all origins. |

---

## CLI Flags

All config keys can be set via CLI flags on the server binary:

| Flag | Config equivalent | Description |
|---|---|---|
| `--port` | `gateway.port` | HTTP port |
| `--dag-dir` | `scheduler.dag_dir` | DAG directory |
| `--db` | `store.path` | SQLite path |
| `--executor` | `executor.type` | `local` or `remote` |
| `--workers` | `executor.local_workers` | Local worker count |
| `--log-format` | — | `text` or `json` |
| `--config` | — | Path to `config.yaml` |

Worker binary flags:

| Flag | Description |
|---|---|
| `--server` | Server URL (required) |
| `--worker-id` | Unique worker identifier (required) |
| `--capacity` | Max concurrent tasks |
| `--tags` | Comma-separated pool affinity tags |
| `--log-format` | `text` or `json` |

---

## Environment Variables

| Variable | Description |
|---|---|
| `SCHEDULER_API_KEY` | Shared secret for worker authentication. If set, workers must include it in the `X-API-Key` header. |
| `SCHEDULER_LOG_FORMAT` | Overrides `--log-format`. `text` or `json`. |
| `SCHEDULER_DAG_DIR` | Overrides `--dag-dir`. |
| `SCHEDULER_DB_PATH` | Overrides `--db`. |
| `SCHEDULER_PORT` | Overrides `--port`. |
