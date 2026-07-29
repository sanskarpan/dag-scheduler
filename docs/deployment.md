# Deployment Guide

---

## Prerequisites

| Component | Minimum | Notes |
|---|---|---|
| Go | 1.26 | For building from source |
| Bun | 1.2 | For building the frontend |
| Docker | 24+ | For container-based deployment |
| SQLite | embedded | No external database needed |

The server binary embeds the built frontend at compile time. The only external dependency at runtime is the filesystem (for the SQLite database and DAG YAML files).

---

## Option 1: Docker Compose

The included `docker-compose.yml` starts a server, two workers, and (optionally) a frontend dev server.

```bash
git clone https://github.com/sanskarpan/dag-scheduler
cd dag-scheduler
docker compose up
```

**Endpoints:**
- UI + API: `http://localhost:8080`
- WebSocket: `ws://localhost:8080/ws`

**Scale workers:**
```bash
docker compose up --scale worker=5 -d
```

**Custom DAGs:**
```bash
# Mount your DAG directory
docker compose run -v /path/to/my/dags:/dags server --dag-dir=/dags
```

**Environment variables:**

| Variable | Description |
|---|---|
| `SCHEDULER_API_KEY` | Shared secret for worker-to-server authentication |
| `SCHEDULER_LOG_FORMAT` | `text` (default) or `json` |

---

## Option 2: Build from Source

### Backend

```bash
# Build the server binary (includes embedded frontend)
go build -trimpath -ldflags="-s -w" -o ./bin/server ./cmd/server

# Build the worker binary
go build -trimpath -ldflags="-s -w" -o ./bin/worker ./cmd/worker
```

### Frontend

```bash
cd frontend
bun install --frozen-lockfile
bun run build
cd ..
```

The built frontend is served statically from `./frontend/dist/` by the server binary when running with `--static-dir=./frontend/dist`.

### Run

```bash
# Server (local executor — no separate worker binary needed)
./bin/server \
  --dag-dir=./dags \
  --db=./data/scheduler.db \
  --executor=local \
  --workers=8 \
  --port=8080

# Server (remote executor — workers connect separately)
./bin/server \
  --dag-dir=./dags \
  --db=./data/scheduler.db \
  --executor=remote \
  --port=8080

# Worker (connects to server)
./bin/worker \
  --server=http://localhost:8080 \
  --worker-id=worker-1 \
  --capacity=4 \
  --log-format=json
```

---

## Option 3: Kubernetes

The server is a single-instance deployment (the scheduler is single-leader). Workers scale freely.

### Server Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: dag-scheduler-server
  namespace: workflows
spec:
  replicas: 1
  selector:
    matchLabels:
      app: dag-scheduler-server
  template:
    metadata:
      labels:
        app: dag-scheduler-server
    spec:
      containers:
        - name: server
          image: ghcr.io/sanskarpan/dag-scheduler:server
          args:
            - --dag-dir=/dags
            - --db=/data/scheduler.db
            - --executor=remote
            - --port=8080
            - --log-format=json
          ports:
            - containerPort: 8080
          env:
            - name: SCHEDULER_API_KEY
              valueFrom:
                secretKeyRef:
                  name: dag-scheduler-secrets
                  key: api-key
          volumeMounts:
            - name: dags
              mountPath: /dags
              readOnly: true
            - name: data
              mountPath: /data
          readinessProbe:
            httpGet:
              path: /api/v1/dags
              port: 8080
            initialDelaySeconds: 3
            periodSeconds: 5
          resources:
            requests:
              cpu: "250m"
              memory: "256Mi"
            limits:
              cpu: "1"
              memory: "512Mi"
      volumes:
        - name: dags
          configMap:
            name: dag-definitions
        - name: data
          persistentVolumeClaim:
            claimName: scheduler-data
---
apiVersion: v1
kind: Service
metadata:
  name: dag-scheduler-server
  namespace: workflows
spec:
  selector:
    app: dag-scheduler-server
  ports:
    - port: 8080
      targetPort: 8080
```

### Worker Deployment

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: dag-scheduler-worker
  namespace: workflows
spec:
  replicas: 4
  selector:
    matchLabels:
      app: dag-scheduler-worker
  template:
    metadata:
      labels:
        app: dag-scheduler-worker
    spec:
      containers:
        - name: worker
          image: ghcr.io/sanskarpan/dag-scheduler:worker
          args:
            - --server=http://dag-scheduler-server:8080
            - --capacity=8
            - --log-format=json
          env:
            - name: SCHEDULER_API_KEY
              valueFrom:
                secretKeyRef:
                  name: dag-scheduler-secrets
                  key: api-key
            - name: WORKER_ID
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
          resources:
            requests:
              cpu: "500m"
              memory: "512Mi"
            limits:
              cpu: "2"
              memory: "2Gi"
```

### ConfigMap for DAGs

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: dag-definitions
  namespace: workflows
data:
  etl_pipeline.yaml: |
    dag_id: etl_pipeline
    schedule: "0 2 * * *"
    start_date: "2026-01-01T00:00:00Z"
    tasks:
      - task_id: extract
        operator: http
        config:
          url: "https://api.example.com/data"
```

### PersistentVolumeClaim

```yaml
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: scheduler-data
  namespace: workflows
spec:
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 10Gi
```

---

## Multi-Node Worker Pools

Workers connect to the server over HTTP. They can run on any host that can reach the server's port.

```bash
# Tag workers for task affinity
./bin/worker --server=http://scheduler:8080 --worker-id=gpu-worker-1 \
  --capacity=2 --tags=gpu,high-memory

./bin/worker --server=http://scheduler:8080 --worker-id=cpu-worker-1 \
  --capacity=16 --tags=cpu
```

Task pool affinity is set in the DAG:

```yaml
tasks:
  - task_id: train_model
    operator: python
    config:
      script: "train.py"
    pool: gpu    # only workers with the 'gpu' tag receive this task
```

---

## Worker Graceful Shutdown

Workers should drain before shutdown to avoid zombie task detection:

```bash
# Signal the worker to drain (no new tasks, finish current)
curl -X POST http://localhost:8080/api/v1/workers/worker-1/drain

# Wait for active_tasks to reach 0, then shut down
kill -TERM $(pgrep worker)
```

The worker binary also handles `SIGTERM` gracefully — it calls `/drain` and waits for in-flight tasks before exiting.

---

## Monitoring

### Metrics endpoint

```bash
curl http://localhost:8080/api/v1/metrics
```

Key metrics to alert on:

| Metric | Alert threshold |
|---|---|
| `scheduler_tick_ms_p99` | > 500ms (scheduler falling behind) |
| `queue_pending` | > 100 for more than 5 minutes (worker shortage) |
| `dead_letter_size` | > 0 (tasks exhausting retries) |
| `zombie_detections` last 5min | > 5 (worker instability) |
| Active workers | 0 (all workers offline) |

### Structured logging

Start the server with `--log-format=json` for structured output:

```json
{"level":"info","time":"2026-01-15T10:30:12Z","msg":"task_started",
 "dag_id":"etl_pipeline","task_id":"transform","worker":"worker-1"}
```

### Health check

```bash
curl http://localhost:8080/api/v1/dags
# 200 OK = server healthy
```

---

## Upgrading

The SQLite schema is forward-compatible within major versions. To upgrade:

1. Drain all workers (`POST /workers/:id/drain`)
2. Wait for in-flight tasks to complete (or set a deadline)
3. Stop the server binary
4. Replace the binary
5. Start the new server (schema migrations run automatically)
6. Restart workers

No run history is lost. In-flight tasks that were interrupted will be requeued by the Reaper when the new server starts.
