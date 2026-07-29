# CHECKLIST.md — DAG Job Scheduler with Dependencies

> Priority: 🔴 blocking · 🟡 important · 🟢 enhancement · 🔵 stretch
> **Phases 1–4 are pure logic with no I/O — they must be fully unit-tested before the scheduler loop is built.**

---

## Phase 0 — Bootstrap (12 tasks)

**Go backend**
- [ ] 🔴 `go mod init dag-scheduler`; add `gopkg.in/yaml.v3`, `github.com/robfig/cron/v3`, `github.com/gorilla/websocket`, `github.com/go-chi/chi/v5`, `github.com/fsnotify/fsnotify`, `modernc.org/sqlite`, `stretchr/testify`
- [ ] 🔴 Directory structure: `cmd/{server,worker}/`, `internal/{dag,state,scheduler,queue,executor,operator,xcom,template,store,simulation,events}/`, `gateway/`, `dags/`, `test/`
- [ ] 🔴 `config.yaml` with all defaults from SPEC §21
- [ ] 🔴 `internal/events/bus.go`: non-blocking `Publish`, `Subscribe(clientID)`, `Unsubscribe`
- [ ] 🔴 `Makefile`: `run`, `run-worker`, `test`, `test-race`, `lint`, `frontend-dev`, `frontend-build`
- [ ] 🔴 `cmd/server/main.go`: parse config, build registry, start scheduler + executor + reaper + gateway

**React frontend**
- [ ] 🔴 `cd frontend && bun create vite . --template react-ts`
- [ ] 🔴 `bun add @xyflow/react @dagrejs/dagre @tanstack/react-query react-router-dom zustand clsx lucide-react d3-scale d3-axis d3-time-format`
- [ ] 🔴 `bun add -d tailwindcss postcss autoprefixer @types/d3-scale @types/d3-axis`; run `bunx tailwindcss init -p`
- [ ] 🔴 `vite.config.ts`: proxy `/api` and `/ws` → `http://localhost:8080`
- [ ] 🔴 `src/api/types.ts`: TypeScript mirror of all Go types (TaskState, DagRun, TaskInstance, all 30 event types)
- [ ] 🔴 `src/App.tsx`: router with 7 routes; QueryClientProvider; WebSocket connection on mount

---

## Phase 1 — DAG Model, Parsing & Graph Algorithms (22 tasks)

- [ ] 🔴 `internal/dag/model.go`: `DAG`, `TaskDef`, `TaskArgs`, `OperatorType` enum (6 operators)
- [ ] 🔴 `TriggerRule` string enum with all 11 values
- [ ] 🔴 `internal/dag/parser.go`: `ParseYAML(data []byte) (*DAG, error)` using `yaml.v3`
- [ ] 🔴 Apply `default_args` to each task where the task doesn't override (retries, retry_delay, timeout, pool)
- [ ] 🔴 Validate: `dag_id` non-empty, unique `task_id`s, `start_date` present, every `depends_on` reference exists
- [ ] 🔴 Default `trigger_rule` to `all_success` when unset
- [ ] 🔴 `internal/dag/graph.go`: `BuildGraph()` — build `upstream`/`downstream` adjacency maps
- [ ] 🔴 Kahn's algorithm topological sort with **deterministic tie-break** (sort ready queue) so topo order is reproducible
- [ ] 🔴 Cycle detection: `len(topoOrder) != len(tasks)` → cycle exists
- [ ] 🔴 `findCycle()`: DFS three-color (white/gray/black) marking; return the exact cycle path for error messages
- [ ] 🔴 `DAG.Upstream(taskID) []string`, `DAG.Downstream(taskID) []string`, `DAG.TopoOrder() []string`, `DAG.Task(id) *TaskDef`
- [ ] 🔴 `DAG.LeafTasks() []string`: tasks with no downstream (used for run finalization)
- [ ] 🔴 `DAG.RootTasks() []string`: tasks with no upstream
- [ ] 🟡 `DAG.CriticalPath(durations map[string]time.Duration) []string`: longest-weight path (for Gantt highlight)
- [ ] 🔴 `internal/dag/schedule.go`: parse cron via `robfig/cron/v3`; support `@daily`, `@hourly`, `@once`, `@weekly` aliases
- [ ] 🔴 `DAG.NextSchedule(after time.Time) time.Time` and `DAG.MostRecentSchedule(before time.Time) time.Time`
- [ ] 🔴 `internal/dag/registry.go`: `Registry{dags map[string]*DAG}` with `Get`, `All`, `Load(dir)`, `Reload()`
- [ ] 🟡 Hot reload: `fsnotify` watcher on `dag_dir`; re-parse changed files; emit `EvtDagParsed` / `EvtDagParseError`
- [ ] 🔴 Unit test `TestGraph_TopoSortDeterministic`: same DAG parsed twice → identical topo order
- [ ] 🔴 Unit test `TestGraph_CycleDetected`: A→B→C→A → error names all three tasks in the cycle
- [ ] 🔴 Unit test `TestGraph_SelfLoop`: A→A → cycle detected
- [ ] 🔴 Unit test `TestGraph_UnknownDependency`: `depends_on: [nonexistent]` → parse error
- [ ] 🔴 Unit test `TestSchedule_CronNext`: `"0 2 * * *"` from 2026-01-01T03:00 → 2026-01-02T02:00
- [ ] 🔴 `go test ./internal/dag/... -race` zero races

---

## Phase 2 — Task State Machine (10 tasks)

- [ ] 🔴 `internal/state/state.go`: `TaskState` with all 11 values from SPEC §6
- [ ] 🔴 `RunState`: `queued`, `running`, `success`, `failed`
- [ ] 🔴 `TaskState.IsTerminal()`, `.IsDone()`, `.IsRunnable()`
- [ ] 🔴 `validTransitions map[TaskState][]TaskState` table matching SPEC §6 exactly
- [ ] 🔴 `CanTransition(from, to TaskState) bool`
- [ ] 🔴 `TaskState.Color() string`: hex color used by the frontend legend (keep Go and TS in sync)
- [ ] 🔴 Unit test `TestState_TerminalHasNoTransitions`: success/failed/upstream_failed/skipped have empty transition lists
- [ ] 🔴 Unit test `TestState_ValidTransitionsOnly`: table-driven over all 121 (from,to) pairs
- [ ] 🔴 Unit test `TestState_RunningToTerminal`: running can reach success, failed, up_for_retry, up_for_reschedule, deferred
- [ ] 🔴 Unit test `TestState_NoResurrection`: no terminal state can transition to a non-terminal state

---

## Phase 3 — Trigger Rules (14 tasks)

**This is the correctness core. Do not proceed until every case passes.**

- [ ] 🔴 `internal/scheduler/triggerrule.go`: `UpstreamCounts{Total, Success, Failed, UpstreamFailed, Skipped, Done}`
- [ ] 🔴 `TriggerDecision` enum: `DecisionWait`, `DecisionRun`, `DecisionSkip`, `DecisionUpstreamFailed`
- [ ] 🔴 `EvaluateTriggerRule(rule, counts) TriggerDecision` — implement all 11 rules exactly as SPEC §7
- [ ] 🔴 `tallyUpstream(ids []string, states map[string]TaskState) UpstreamCounts`
- [ ] 🔴 Unit test `TestTrigger_AllSuccess`: all success → Run; one failed → UpstreamFailed; one skipped (no failures) → Skip; partial → Wait
- [ ] 🔴 Unit test `TestTrigger_AllSuccess_FailBeatsSkip`: one skipped + one failed observed together → UpstreamFailed (failure checked first)
- [ ] 🔴 Unit test `TestTrigger_AllFailed`: all failed → Run; any success → Skip
- [ ] 🔴 Unit test `TestTrigger_AllDone`: all terminal → Run regardless of mix; partial → Wait
- [ ] 🔴 Unit test `TestTrigger_AllDoneMinOneSuccess`: all done + ≥1 success → Run; all done + 0 success → Skip
- [ ] 🔴 Unit test `TestTrigger_OneSuccess`: ≥1 success → Run immediately (doesn't wait for others); all done + 0 success → Skip
- [ ] 🔴 Unit test `TestTrigger_OneFailed`: ≥1 failed → Run immediately
- [ ] 🔴 Unit test `TestTrigger_NoneFailed`: any failure → UpstreamFailed; all done with skips → Run
- [ ] 🔴 Unit test `TestTrigger_NoneFailedMinOneSuccess`: all skipped → Skip; ≥1 success no failures → Run
- [ ] 🔴 Unit test `TestTrigger_NoneSkipped`: any skip → Skip; all done no skips → Run
- [ ] 🔴 Unit test `TestTrigger_TableDriven`: exhaustive matrix — 11 rules × 12 upstream-count combinations = 132 assertions

---

## Phase 4 — Retry Logic (8 tasks)

- [ ] 🔴 `internal/scheduler/retry.go`: `NextRetryDelay(base, attempt, backoff, max) time.Duration`
- [ ] 🔴 Exponential: `base * 2^(attempt-1)`, capped at `max`
- [ ] 🔴 Full jitter: `rand.Float64() * exp`, floored at `exp * 0.1` (never instant retry)
- [ ] 🔴 When `backoff == false`: return `base` unchanged
- [ ] 🔴 Unit test `TestRetry_ExponentialGrowth`: with backoff and no jitter cap, attempt 1..5 delays are monotonically increasing in expectation
- [ ] 🔴 Unit test `TestRetry_CappedAtMax`: attempt 20 with max=10m never exceeds 10m
- [ ] 🔴 Unit test `TestRetry_JitterBounds`: 1000 samples all fall in `[0.1*exp, exp)`
- [ ] 🔴 Unit test `TestRetry_NoBackoffIsConstant`: `backoff=false` → same delay every attempt

---

## Phase 5 — Metadata Store (18 tasks)

- [ ] 🔴 `internal/store/models.go`: `DagRun`, `TaskInstance`, `TaskInstanceKey`, `DeadLetterEntry`
- [ ] 🔴 `TaskInstanceKey{DagID, RunID, TaskID, TryNumber}` + `String()` + `Parse()`
- [ ] 🔴 `internal/store/store.go`: `MetadataStore` interface — all 24 methods from SPEC §15
- [ ] 🔴 `internal/store/memory.go`: in-memory implementation with `sync.RWMutex`
- [ ] 🔴 `CreateDagRun`, `GetDagRun`, `ListActiveDagRuns`, `ListDagRuns`, `CountActiveDagRuns`, `LatestDagRun`, `UpdateDagRunState`
- [ ] 🔴 `CreateTaskInstances(run, dag)`: create one TI per task in NONE state with resolved config
- [ ] 🔴 `GetTaskInstance`, `ListTaskInstances`, `ListScheduledTaskInstances(limit)`
- [ ] 🔴 `TransitionTask(key, to, reason)`: validate via `CanTransition`; reject invalid; record timestamp + reason; emit event
- [ ] 🔴 `ListTasksReadyForRetry(now)`: `state == up_for_retry AND next_retry_at <= now`
- [ ] 🔴 `ListStuckQueuedTasks(timeout)`: `state == queued AND queued_at < now - timeout`
- [ ] 🔴 `ListTimedOutRunningTasks()`: `state == running AND started_at + execution_timeout < now`
- [ ] 🔴 `CountRunningOrQueued()`, `CountRunningTasksInDag(dagID)`
- [ ] 🔴 `PreviousRunTaskSucceeded(dagID, taskID, before)`: for `depends_on_past`
- [ ] 🔴 `AppendLog(key, line)`, `GetLogs(key)`
- [ ] 🔴 `PushToDeadLetter`, `ListDeadLetter`, `ReplayDeadLetter`
- [ ] 🟡 `internal/store/sqlite.go`: SQLite implementation (`modernc.org/sqlite`, pure Go, no cgo); same interface
- [ ] 🔴 Unit test `TestStore_TransitionRejectsInvalid`: success → running returns error
- [ ] 🔴 Unit test `TestStore_CreateTaskInstances`: 10-task DAG → 10 TIs all in NONE with correct config resolution
- [ ] 🔴 `go test ./internal/store/... -race` zero races

---

## Phase 6 — Task Queue with Leases (14 tasks)

- [ ] 🔴 `internal/queue/heap.go`: `priorityHeap` implementing `container/heap` — order by `Priority DESC`, then `EnqueuedAt ASC`
- [ ] 🔴 `internal/queue/queue.go`: `QueuedTask{TIKey, Priority, EnqueuedAt, ClaimedBy, ClaimedAt, LeaseUntil}`
- [ ] 🔴 `TaskQueue{mu, pending *priorityHeap, inFlight map[TaskInstanceKey]*QueuedTask}`
- [ ] 🔴 `TaskQueue.Push(t *QueuedTask)`
- [ ] 🔴 `TaskQueue.Claim(workerID, leaseDuration) (*QueuedTask, bool)`: atomic pop + set lease; emit `EvtTaskClaimed`
- [ ] 🔴 `TaskQueue.ExtendLease(key, workerID, d) error`: reject if not in-flight or not lease owner
- [ ] 🔴 `TaskQueue.Ack(key, workerID) error`: remove from in-flight; reject non-owner
- [ ] 🔴 `TaskQueue.Nack(key, workerID) error`: return to pending (voluntary release)
- [ ] 🔴 `TaskQueue.ExpiredLeases(now) []*QueuedTask`: remove and return all whose `LeaseUntil < now`
- [ ] 🔴 `TaskQueue.Depth() (pending, inFlight int)` for metrics
- [ ] 🔴 Unit test `TestQueue_PriorityOrder`: push priority 1,5,3 → claim returns 5,3,1
- [ ] 🔴 Unit test `TestQueue_LeaseExclusivity`: two workers claim concurrently → each gets a different task, never the same one
- [ ] 🔴 Unit test `TestQueue_AckByNonOwner`: worker B acking worker A's task → `ErrNotLeaseOwner`
- [ ] 🔴 Unit test `TestQueue_ExpiredLeases`: claim with 10ms lease; sleep 20ms; `ExpiredLeases` returns it and clears in-flight
- [ ] 🔴 `go test ./internal/queue/... -race -count=5` zero races

---

## Phase 7 — Pool Manager (6 tasks)

- [ ] 🔴 `internal/scheduler/pool.go`: `PoolManager{mu, pools map[string]*Pool}`
- [ ] 🔴 `Pool{Name string, Slots int, Used int}`
- [ ] 🔴 `PoolManager.TryAcquire(poolName) bool`: increment if slots available; emit `EvtPoolSlotAcquired` / `EvtPoolExhausted`
- [ ] 🔴 `PoolManager.Release(poolName)`: decrement; emit `EvtPoolSlotReleased`
- [ ] 🔴 `PoolManager.Stats() map[string]PoolStats`: total/used/queued per pool
- [ ] 🔴 Unit test `TestPool_ExhaustionBlocks`: pool of 3; 4th `TryAcquire` returns false

---

## Phase 8 — Scheduler Loop (22 tasks)

- [ ] 🔴 `internal/scheduler/scheduler.go`: `Scheduler{registry, store, queue, pools, bus, cfg}`
- [ ] 🔴 `Scheduler.Run(ctx)`: `time.Ticker` loop with context cancellation
- [ ] 🔴 `Scheduler.tick(ctx)`: 5 steps in order (create runs → schedule → enqueue → retries → finalize)

**Step 1: create DAG runs**
- [ ] 🔴 `createDagRuns`: skip DAGs with empty schedule or paused flag
- [ ] 🔴 Respect `max_active_runs` per DAG
- [ ] 🔴 Airflow interval semantics: run for `[logical, logical+interval)` triggers **after** interval ends
- [ ] 🔴 `catchup: true` → create all missed runs from `start_date`; `catchup: false` → only the most recent
- [ ] 🔴 Emit `EvtDagRunCreated`; create task instances via `store.CreateTaskInstances`

**Step 2: evaluate dependencies**
- [ ] 🔴 `scheduleDagRun(run)`: walk tasks in **topological order** so decisions propagate within one tick
- [ ] 🔴 Root tasks (no upstream) → immediately `SCHEDULED`
- [ ] 🔴 Non-root: `tallyUpstream` + `EvaluateTriggerRule` → transition per decision
- [ ] 🔴 `depends_on_past`: check previous run's same task succeeded before allowing `SCHEDULED`
- [ ] 🔴 Emit `EvtTriggerEvaluated` with the counts and decision (frontend shows this trace)

**Step 3: enqueue (critical section)**
- [ ] 🔴 `enqueueReadyTasks`: hold pool lock for the whole section
- [ ] 🔴 Compute `globalSlots = parallelism - countRunningOrQueued`; bail if ≤ 0
- [ ] 🔴 Sort candidates: priority DESC, then logical_date ASC
- [ ] 🔴 Per-DAG `max_active_tasks` check
- [ ] 🔴 Per-pool `TryAcquire` check
- [ ] 🔴 Transition to `QUEUED` + push to `TaskQueue`

**Steps 4–5**
- [ ] 🔴 `processRetries`: `ListTasksReadyForRetry(now)` → transition to `SCHEDULED`
- [ ] 🔴 `finalizeDagRuns`: run is `success` iff all leaf tasks succeeded or skipped; `failed` iff any leaf failed/upstream_failed
- [ ] 🔴 Emit `EvtSchedulerTick` with tick duration and active run count
- [ ] 🔴 Unit test `TestScheduler_LinearDag`: A→B→C; tick until complete; verify order A,B,C
- [ ] 🔴 Unit test `TestScheduler_RespectsParallelism`: parallelism=2, 10 ready tasks → at most 2 queued+running at any time

---

## Phase 9 — Operators (20 tasks)

- [ ] 🔴 `internal/operator/operator.go`: `Operator` interface, `ExecRequest`, `ExecResult`
- [ ] 🔴 `internal/template/render.go`: render `{{ ds }}`, `{{ ds_nodash }}`, `{{ run_id }}`, `{{ dag_id }}`, `{{ task_id }}`, `{{ ts }}`, `{{ try_number }}`
- [ ] 🔴 Template function `{{ xcom('task_id', 'key') }}` resolving through `XComReader`
- [ ] 🔴 `internal/operator/shell.go`: `exec.CommandContext`; stream stdout+stderr line-by-line to `req.Logger`; exit 0 = success
- [ ] 🔴 Shell operator: honor `ctx` cancellation → kill process group on timeout
- [ ] 🔴 `internal/operator/http.go`: configurable method/URL/headers/body; success on 2xx; response body → XCom under key `response`
- [ ] 🔴 HTTP operator: respect `execution_timeout` via request context
- [ ] 🔴 `internal/operator/python.go`: `python3 -c` or script path; parse JSON stdout into XCom
- [ ] 🔴 `internal/operator/noop.go`: immediate success (join/anchor nodes)
- [ ] 🔴 `internal/operator/sensor.go`: `poke()` for types `file`, `http`, `xcom`
- [ ] 🔴 Sensor **poke mode**: sleep in-place holding the worker slot until success or timeout
- [ ] 🔴 Sensor **reschedule mode**: return `ExecResult{State: UpForReschedule, Reschedule: &interval}` releasing the slot
- [ ] 🔴 Scheduler handles `UP_FOR_RESCHEDULE`: set `next_poke_at`, transition back to `SCHEDULED` when elapsed
- [ ] 🔴 Emit `EvtSensorPoke` / `EvtSensorReschedule`
- [ ] 🔴 `internal/operator/branch.go`: evaluate condition expression; return `BranchTake: taskID`
- [ ] 🔴 Branch skip propagation: all downstream tasks reachable **only** through untaken branches → `SKIPPED`
- [ ] 🔴 Unit test `TestOperator_ShellSuccess`: `echo hello` → success, log contains "hello"
- [ ] 🔴 Unit test `TestOperator_ShellFailure`: `exit 1` → failed
- [ ] 🔴 Unit test `TestOperator_ShellTimeout`: `sleep 10` with 100ms timeout → process killed, failed
- [ ] 🔴 Unit test `TestOperator_BranchSkipsUntaken`: 2-branch DAG; verify untaken branch and its descendants are SKIPPED

---

## Phase 10 — XCom (6 tasks)

- [ ] 🔴 `internal/xcom/xcom.go`: `XComEntry`, `XComStore` interface
- [ ] 🔴 In-memory implementation keyed by `(dag_id, run_id, task_id, key)`
- [ ] 🔴 `Push`: reject values > `MaxXComValueBytes` (48KB) with a clear error
- [ ] 🔴 `Pull`, `PullAll`, `Clear(dagID, runID)`
- [ ] 🔴 Emit `EvtXComPush` on every push
- [ ] 🔴 Unit test `TestXCom_UpstreamToDownstream`: task A pushes; task B pulls; value matches; size limit enforced

---

## Phase 11 — Local Executor (12 tasks)

- [ ] 🔴 `internal/executor/executor.go`: `Executor` interface (`Run(ctx)`, `Stats()`)
- [ ] 🔴 `internal/executor/local.go`: `LocalExecutor` with N worker goroutines via `errgroup`
- [ ] 🔴 `workerLoop`: poll `queue.Claim(workerID, leaseDuration)`; on hit, execute
- [ ] 🔴 `execute()`: transition to `RUNNING`; build `ExecRequest` with templates + XCom reader; invoke operator
- [ ] 🔴 Heartbeat goroutine per running task: `queue.ExtendLease` every `heartbeat_interval`
- [ ] 🔴 On success: push XCom, transition `SUCCESS`, `queue.Ack`, `pools.Release`
- [ ] 🔴 On failure: `handleFailure` — increment try, compute `NextRetryDelay`, transition `UP_FOR_RETRY` or `FAILED`+DLQ
- [ ] 🔴 On `UP_FOR_RESCHEDULE`: transition and release slot without incrementing try number
- [ ] 🔴 On branch result: mark untaken downstream tasks `SKIPPED`
- [ ] 🔴 Stream log lines to store + emit `EvtTaskLog` for live tailing
- [ ] 🔴 Emit `EvtTaskStarted`, `EvtTaskSuccess`, `EvtTaskFailed`, `EvtTaskRetry`
- [ ] 🔴 Integration test `TestLocalExecutor_EndToEnd`: 5-task DAG runs to completion via local executor

---

## Phase 12 — Remote Executor & Worker Protocol (16 tasks)

- [ ] 🟡 `internal/executor/worker_registry.go`: `WorkerRegistration`, `WorkerState` enum
- [ ] 🟡 `WorkerRegistry.Register`, `Heartbeat(id, activeTasks)`, `Drain(id)`, `Deregister(id)`, `List()`
- [ ] 🟡 `WorkerRegistry.DetectDeadWorkers(timeout) []string`: mark offline, emit `EvtWorkerOffline`
- [ ] 🟡 `internal/executor/remote.go`: `RemoteExecutor` serving the worker HTTP protocol
- [ ] 🟡 `POST /workers/register` handler
- [ ] 🟡 `POST /workers/:id/heartbeat` handler → update `LastHeartbeat`
- [ ] 🟡 `POST /tasks/claim` handler: `queue.Claim` + return full task payload (operator, config, templates, XCom) or 204
- [ ] 🟡 `POST /tasks/:key/heartbeat` handler → `queue.ExtendLease`
- [ ] 🟡 `POST /tasks/:key/complete` handler: `{state, xcom, logs, error}` → apply result, `queue.Ack`, release pool
- [ ] 🟡 Task routing by tags: worker with tag `gpu` only receives tasks whose pool/queue matches
- [ ] 🟡 `cmd/worker/main.go`: standalone worker binary — register, claim loop, heartbeat, complete
- [ ] 🟡 Worker graceful shutdown: on SIGTERM, drain (finish current tasks, claim no new), then deregister
- [ ] 🟡 Worker-side idempotency: include `try_number` in the key so a duplicate delivery is detectable
- [ ] 🟡 Integration test `TestRemoteWorker_ClaimAndComplete`: spawn worker process; verify task executes
- [ ] 🟡 Integration test `TestRemoteWorker_HeartbeatKeepsLease`: long task with heartbeats never gets reaped
- [ ] 🟡 `go test ./internal/executor/... -race` zero races

---

## Phase 13 — Reaper (12 tasks)

- [ ] 🔴 `internal/scheduler/reaper.go`: `Reaper{queue, workers, store, bus, cfg}`
- [ ] 🔴 `Reaper.Run(ctx)`: ticker at `reaper_interval` (default 5s)
- [ ] 🔴 Step 1: `workers.DetectDeadWorkers(worker_heartbeat_timeout)`
- [ ] 🔴 Step 2: `queue.ExpiredLeases(now)` → for each, emit `EvtZombieDetected`
- [ ] 🔴 Zombie handling: `try_number < max_retries` → `UP_FOR_RETRY`; else `FAILED` + push to DLQ
- [ ] 🔴 Step 3: `ListStuckQueuedTasks(queued_task_timeout)` → `UP_FOR_RETRY`
- [ ] 🔴 Step 4: `ListTimedOutRunningTasks()` → `UP_FOR_RETRY`, emit `EvtTaskTimeout`
- [ ] 🔴 Release pool slots for all reaped tasks
- [ ] 🔴 Emit `EvtLeaseExpired`, `EvtDeadLetterPush`
- [ ] 🔴 Integration test `TestReaper_WorkerCrashRequeues`: kill worker mid-task; verify task re-executes and DAG completes
- [ ] 🔴 Integration test `TestReaper_HeartbeatPreventsReap`: task with active heartbeats survives 3× lease duration
- [ ] 🔴 Integration test `TestReaper_RetriesExhaustedGoesToDLQ`: zombie with try_number == max_retries → DLQ

---

## Phase 14 — REST Gateway + WebSocket (20 tasks)

- [ ] 🔴 `gateway/server.go`: Chi router, CORS for `localhost:5173`, graceful shutdown
- [ ] 🔴 `gateway/websocket.go`: upgrade, subscribe to bus, send loop, optional `?dag_id=` filter
- [ ] 🔴 `gateway/sse.go`: `text/event-stream` for log following
- [ ] 🔴 `GET /dags`, `GET /dags/:dagId`
- [ ] 🔴 `GET /dags/:dagId/graph`: return `{nodes, edges}` shaped for React Flow (id, type, data, source, target)
- [ ] 🔴 `POST /dags/:dagId/trigger`, `/pause`, `/unpause`
- [ ] 🔴 `POST /dags/validate`: parse YAML body, return cycle path on error (no persistence)
- [ ] 🔴 `POST /dags/reload`
- [ ] 🔴 `GET /dags/:dagId/runs`, `GET /dags/:dagId/runs/:runId`
- [ ] 🔴 `POST /dags/:dagId/runs/:runId/clear`, `DELETE /dags/:dagId/runs/:runId`
- [ ] 🟡 `POST /dags/:dagId/backfill` `{start_date, end_date}`
- [ ] 🔴 `GET /dags/:dagId/runs/:runId/tasks/:taskId` (with trigger-rule evaluation trace)
- [ ] 🔴 `GET .../tasks/:taskId/logs` (with `?follow=true` → SSE)
- [ ] 🔴 `POST .../tasks/:taskId/clear`, `POST .../tasks/:taskId/mark`
- [ ] 🔴 `GET /dags/:dagId/runs/:runId/xcom`
- [ ] 🟡 All 8 worker endpoints from SPEC §17
- [ ] 🔴 `GET /workers`
- [ ] 🔴 `GET /pools`, `POST /pools`
- [ ] 🔴 `GET /deadletter`, `POST /deadletter/:key/replay`
- [ ] 🔴 `GET /metrics`, `GET /scenarios`, `POST /scenarios/:name/run`

---

## Phase 15 — Demo Scenarios (14 tasks)

- [ ] 🟡 `internal/simulation/scenarios.go`: scenario runner with speed multiplier + step mode
- [ ] 🟡 `simple_linear`: A→B→C all succeed
- [ ] 🟡 `fan_out_fan_in`: 1 → 4 parallel → 1 join
- [ ] 🟡 `retry_storm`: task fails 3× then succeeds; backoff intervals visible in Gantt
- [ ] 🟡 `upstream_failure`: middle task fails → downstream `upstream_failed`; `all_done` cleanup still runs
- [ ] 🟡 `branch_skip`: branch operator; untaken path skipped; skip propagates
- [ ] 🟡 `trigger_rules`: one DAG, 6 downstream tasks each with a different rule, one failing upstream → side-by-side outcomes
- [ ] 🟡 `worker_crash`: kill worker mid-task; Reaper requeues; DAG still completes
- [ ] 🟡 `pool_contention`: 10 tasks, pool of 3 → queueing visible
- [ ] 🟡 `sensor_wait`: reschedule-mode sensor; worker slot released between pokes
- [ ] 🟡 `backfill`: catchup enabled; 7 historical runs created and executed
- [ ] 🟡 `cycle_detection`: load invalid DAG; API returns exact cycle path
- [ ] 🟡 `dead_letter`: retries exhausted → DLQ → manual replay succeeds
- [ ] 🟡 `long_running`: 60s task with heartbeats; demonstrates lease extension

---

## Phase 16 — Frontend: Foundation + DAG Canvas (20 tasks)

- [ ] 🔴 `src/api/client.ts`: typed fetch wrapper with error handling
- [ ] 🔴 `src/api/queries.ts`: TanStack Query hooks — `useDags`, `useDag`, `useDagGraph`, `useRuns`, `useRun`, `useTaskInstance`, `useWorkers`, `usePools`
- [ ] 🔴 `src/ws/client.ts`: WebSocket with exponential backoff reconnect (1s→2s→4s→max 30s)
- [ ] 🔴 `src/store/events.ts`: zustand store; WS events mutate task states; invalidate relevant TanStack queries
- [ ] 🔴 `src/lib/layout.ts`: `getLayoutedElements` with dagre — **remember the center→top-left conversion**
- [ ] 🔴 `src/lib/format.ts`: `formatDuration`, `formatRelativeTime`, `stateColor`
- [ ] 🔴 `src/components/TaskNode.tsx`: custom React Flow node with all 11 state styles
- [ ] 🔴 TaskNode shows: operator icon, task_id, state, try count, duration, non-default trigger rule
- [ ] 🔴 Running state → `animate-pulse`
- [ ] 🔴 `src/components/DagCanvas.tsx`: `<ReactFlow>` with `nodeTypes={{ task: TaskNode }}`
- [ ] 🔴 Auto-layout on graph load; re-layout on direction toggle (LR ↔ TB)
- [ ] 🔴 `<Background />`, `<Controls />`, `<MiniMap />` from `@xyflow/react`
- [ ] 🔴 Live state updates: WS event → zustand → node `data.state` → re-render with new color
- [ ] 🟡 Animated edges (`animated: true`) while the source task is running
- [ ] 🟡 Skipped-branch edges rendered dashed and gray
- [ ] 🟡 Click node → open Task Detail Drawer
- [ ] 🟡 Edge hover tooltip: the target's trigger rule
- [ ] 🟡 Toolbar: Trigger Run · Pause/Unpause · Clear Run · Backfill · Layout toggle
- [ ] 🟢 Critical path highlight toggle (thicker outline on longest-duration path)
- [ ] 🟢 Node search / filter by state

---

## Phase 17 — Frontend: Views 2–7 (30 tasks)

**View 2 — Run History Grid**
- [ ] 🔴 `src/components/GridView.tsx`: X = runs (newest right), Y = tasks (topo order)
- [ ] 🔴 Cell colored by task state; sticky task-ID column; horizontal scroll
- [ ] 🔴 Column header: run_id, logical date, run state badge
- [ ] 🔴 Click cell → Task Drawer; click header → load run into DAG Canvas
- [ ] 🟡 Cell hover tooltip: duration + try count
- [ ] 🟢 Filter by run state; date-range picker

**View 3 — Task Detail Drawer**
- [ ] 🔴 `src/components/TaskDrawer.tsx`: slide-over panel
- [ ] 🔴 Header: dag/run/task + state badge; timings section
- [ ] 🔴 Try history table: attempt, state, duration, worker, failure reason
- [ ] 🔴 **Trigger rule evaluation trace** rendered from `EvtTriggerEvaluated` data
- [ ] 🔴 Upstream/downstream lists with live states
- [ ] 🔴 Resolved config with templates rendered
- [ ] 🟡 XCom pushed by this task
- [ ] 🔴 Actions: Clear · Mark Success · Mark Failed · View Logs

**View 4 — Log Viewer**
- [ ] 🔴 `src/components/LogViewer.tsx`: SSE stream via `EventSource`
- [ ] 🔴 Auto-scroll with pause-on-scroll-up
- [ ] 🟡 ANSI color rendering
- [ ] 🟡 Per-try tabs; search/filter; download button

**View 5 — Gantt Chart**
- [ ] 🟡 `src/components/GanttChart.tsx`: `d3-scaleTime` X-axis, task rows on Y
- [ ] 🟡 Stacked bars: queued (light) + running (solid); colored by final state
- [ ] 🟡 Retry attempts as separate bars on the same row
- [ ] 🟡 Critical path outlined
- [ ] 🟢 Hover tooltip with exact timings; zoom/brush on time axis

**View 6 — Worker Fleet**
- [ ] 🟡 `src/components/WorkerFleet.tsx`: card grid
- [ ] 🟡 Per worker: ID, hostname, state badge, capacity bar, tags, heartbeat age
- [ ] 🟡 Heartbeat freshness color: green <5s, yellow <15s, red >15s
- [ ] 🟡 Currently executing tasks listed; click → Task Drawer
- [ ] 🟡 **Kill Worker** button (demo) → watch Reaper requeue

**View 7 — Scenarios + Metrics**
- [ ] 🔴 `src/components/ScenarioPanel.tsx`: dropdown + Run + Speed slider + Step Mode
- [ ] 🟡 Metrics cards: tick duration p50/p99, queue depth, throughput, success rate, worker capacity, pool bars, zombie count, DLQ size
- [ ] 🟡 Dead letter table with Replay button
- [ ] 🟢 Live scenario narration panel

---

## Phase 18 — Integration Tests & Polish (16 tasks)

**Integration tests**
- [ ] 🔴 `TestE2E_LinearDagCompletes`: A→B→C; all success; run state = success
- [ ] 🔴 `TestE2E_UpstreamFailurePropagates`: B fails → C = upstream_failed; `all_done` cleanup task still runs
- [ ] 🔴 `TestE2E_RetryThenSuccess`: task fails twice then succeeds; try_number == 3; run success
- [ ] 🔴 `TestE2E_RetriesExhausted`: always-failing task → FAILED after max_retries; DLQ has entry
- [ ] 🔴 `TestE2E_BranchSkipPropagation`: untaken branch and all its descendants = SKIPPED
- [ ] 🔴 `TestE2E_WorkerCrashRecovery`: kill worker mid-task; Reaper requeues; DAG completes
- [ ] 🔴 `TestE2E_ParallelismRespected`: parallelism=2 with 10 ready tasks; sample concurrency — never exceeds 2
- [ ] 🟡 `TestE2E_PoolContention`: pool of 3, 10 tasks; never more than 3 running in that pool
- [ ] 🟡 `TestE2E_CatchupBackfill`: start_date 7 days ago, daily schedule, catchup=true → exactly 7 runs
- [ ] 🟡 `TestE2E_DependsOnPast`: run N+1's task blocked until run N's same task succeeds
- [ ] 🟡 `TestE2E_SensorReschedule`: reschedule sensor releases worker slot; another task runs during the wait

**Quality**
- [ ] 🔴 `go test ./... -race -count=3` zero data races
- [ ] 🟡 `golangci-lint run` zero errors
- [ ] 🟡 `bun run tsc --noEmit` zero type errors; TypeScript strict mode
- [ ] 🟢 `README.md`: architecture diagram, DAG YAML reference, setup, all 7 views described
- [ ] 🟢 Example DAGs in `dags/examples/` covering every operator and trigger rule

---

## Summary

| Phase | Tasks |
|-------|-------|
| 0. Bootstrap | 12 |
| 1. DAG Model, Parsing & Graph | 22 |
| 2. Task State Machine | 10 |
| 3. Trigger Rules | 14 |
| 4. Retry Logic | 8 |
| 5. Metadata Store | 18 |
| 6. Task Queue with Leases | 14 |
| 7. Pool Manager | 6 |
| 8. Scheduler Loop | 22 |
| 9. Operators | 20 |
| 10. XCom | 6 |
| 11. Local Executor | 12 |
| 12. Remote Executor & Workers | 16 |
| 13. Reaper | 12 |
| 14. REST Gateway + WebSocket | 20 |
| 15. Demo Scenarios | 14 |
| 16. Frontend: Foundation + DAG Canvas | 20 |
| 17. Frontend: Views 2–7 | 30 |
| 18. Integration Tests & Polish | 16 |
| **TOTAL** | **292** |
