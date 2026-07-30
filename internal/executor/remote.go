package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"dag-scheduler/internal/events"
	"dag-scheduler/internal/queue"
	"dag-scheduler/internal/scheduler"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"
	"dag-scheduler/internal/xcom"
)

// RemoteExecutor serves the HTTP endpoints used by remote worker processes.
// Workers call: register → claim loop → heartbeat → complete
type RemoteExecutor struct {
	workerReg *WorkerRegistry
	taskQueue *queue.TaskQueue
	st        store.MetadataStore
	xcomSt    xcom.XComStoreReader
	pools     *scheduler.PoolManager
	bus       *events.Bus
}

func NewRemoteExecutor(
	workerReg *WorkerRegistry,
	q *queue.TaskQueue,
	st store.MetadataStore,
	xcomSt xcom.XComStoreReader,
	pools *scheduler.PoolManager,
	bus *events.Bus,
) *RemoteExecutor {
	return &RemoteExecutor{
		workerReg: workerReg,
		taskQueue: q,
		st:        st,
		xcomSt:    xcomSt,
		pools:     pools,
		bus:       bus,
	}
}

// Mount registers all worker routes onto a chi router.
func (re *RemoteExecutor) Mount(r chi.Router) {
	r.Post("/workers/register", re.registerWorker)
	r.Post("/workers/{id}/heartbeat", re.workerHeartbeat)
	r.Post("/workers/{id}/drain", re.drainWorker)
	r.Delete("/workers/{id}", re.deregisterWorker)
	r.Post("/tasks/claim", re.claimTask)
	r.Post("/tasks/{key}/heartbeat", re.taskHeartbeat)
	r.Post("/tasks/{key}/complete", re.completeTask)
}

func (re *RemoteExecutor) Run(_ context.Context) error { return nil }

func (re *RemoteExecutor) Stats() Stats {
	workers := re.workerReg.List()
	active := 0
	cap := 0
	for _, w := range workers {
		cap += w.Capacity
		active += w.ActiveTasks
	}
	return Stats{ActiveWorkers: len(workers), TotalCapacity: cap, ActiveTasks: active}
}

// --- HTTP Handlers ---

func (re *RemoteExecutor) registerWorker(w http.ResponseWriter, r *http.Request) {
	var reg WorkerRegistration
	if err := json.NewDecoder(r.Body).Decode(&reg); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if reg.WorkerID == "" || reg.Capacity <= 0 {
		http.Error(w, "worker_id and capacity are required", http.StatusBadRequest)
		return
	}
	re.workerReg.Register(reg)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(reg)
}

func (re *RemoteExecutor) workerHeartbeat(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	var body struct {
		ActiveTasks int `json:"active_tasks"`
	}
	json.NewDecoder(r.Body).Decode(&body)
	if !re.workerReg.Heartbeat(id, body.ActiveTasks) {
		http.Error(w, "worker not found", http.StatusNotFound)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (re *RemoteExecutor) drainWorker(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	re.workerReg.Drain(id)
	w.WriteHeader(http.StatusNoContent)
}

func (re *RemoteExecutor) deregisterWorker(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	re.workerReg.Deregister(id)
	w.WriteHeader(http.StatusNoContent)
}

type claimRequest struct {
	WorkerID string `json:"worker_id"`
}

type claimResponse struct {
	Task         *queue.QueuedTask  `json:"task"`
	TaskInstance *store.TaskInstance `json:"task_instance"`
	Config       map[string]any     `json:"config"`
}

func (re *RemoteExecutor) claimTask(w http.ResponseWriter, r *http.Request) {
	var req claimRequest
	json.NewDecoder(r.Body).Decode(&req)
	if req.WorkerID == "" {
		http.Error(w, "worker_id required", http.StatusBadRequest)
		return
	}
	if re.workerReg.IsDraining(req.WorkerID) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "draining"})
		return
	}

	task, ok := re.taskQueue.Claim(req.WorkerID, 60*time.Second)
	if !ok {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	ti, err := re.st.GetTaskInstance(r.Context(), task.TIKey)
	if err != nil {
		re.taskQueue.Nack(task.TIKey, req.WorkerID)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Bug 51: transition to StateRunning immediately so the reaper's stuck-queued
	// timeout doesn't fire while the remote worker is actively executing the task.
	if err := re.st.TransitionTask(r.Context(), task.TIKey, state.StateRunning, "claimed by "+req.WorkerID); err != nil {
		re.taskQueue.Nack(task.TIKey, req.WorkerID)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(claimResponse{
		Task:         task,
		TaskInstance: ti,
		Config:       ti2RemoteConfig(ti),
	})
}

func (re *RemoteExecutor) taskHeartbeat(w http.ResponseWriter, r *http.Request) {
	keyStr := chi.URLParam(r, "key")
	var body struct {
		WorkerID string `json:"worker_id"`
	}
	json.NewDecoder(r.Body).Decode(&body)

	key, err := store.ParseTaskInstanceKey(keyStr)
	if err != nil {
		http.Error(w, "invalid key", http.StatusBadRequest)
		return
	}
	if err := re.taskQueue.ExtendLease(key, body.WorkerID, 60*time.Second); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type completeRequest struct {
	WorkerID string         `json:"worker_id"`
	State    string         `json:"state"`
	XCom     map[string]any `json:"xcom,omitempty"`
	Logs     []string       `json:"logs,omitempty"`
	Error    string         `json:"error,omitempty"`
}

func (re *RemoteExecutor) completeTask(w http.ResponseWriter, r *http.Request) {
	keyStr := chi.URLParam(r, "key")
	var req completeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	key, err := store.ParseTaskInstanceKey(keyStr)
	if err != nil {
		http.Error(w, "invalid key", http.StatusBadRequest)
		return
	}

	ti, err := re.st.GetTaskInstance(r.Context(), key)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	for _, line := range req.Logs {
		_ = re.st.AppendLog(r.Context(), key, line)
	}

	if len(req.XCom) > 0 {
		for k, v := range req.XCom {
			b, _ := json.Marshal(v)
			_ = re.xcomSt.Push(r.Context(), xcom.XComEntry{
				DagID:  key.DagID,
				RunID:  key.RunID,
				TaskID: key.TaskID,
				Key:    k,
				Value:  b,
			})
		}
	}

	// Ack the lease (idempotent on error)
	_ = re.taskQueue.Ack(key, req.WorkerID)

	var toState state.TaskState
	switch req.State {
	case "success":
		toState = state.StateSuccess
	case "failed":
		toState = state.StateFailed
		if ti.TryNumber < ti.MaxRetries {
			toState = state.StateUpForRetry
			// Bug 24: set NextRetryAt so processRetries can pick this task up.
			delay := scheduler.NextRetryDelay(ti.RetryDelay, ti.TryNumber+1, ti.RetryBackoff, ti.RetryBackoffMax)
			_ = re.st.SetNextRetryAt(r.Context(), key, time.Now().Add(delay))
		} else {
			_ = re.st.PushToDeadLetter(r.Context(), key, req.Error)
		}
	default:
		http.Error(w, fmt.Sprintf("unknown state: %s", req.State), http.StatusBadRequest)
		return
	}

	if err := re.st.TransitionTask(r.Context(), key, toState, req.Error); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Release the pool slot only after a successful state transition.
	re.pools.Release(ti.Pool)

	switch toState {
	case state.StateSuccess:
		re.bus.Publish(events.Event{Type: events.EvtTaskSuccess, Extra: map[string]any{
			"dag_id": key.DagID, "run_id": key.RunID, "task_id": key.TaskID,
		}})
	case state.StateUpForRetry:
		re.bus.Publish(events.Event{Type: events.EvtTaskRetry, Extra: map[string]any{
			"dag_id": key.DagID, "run_id": key.RunID, "task_id": key.TaskID, "error": req.Error,
		}})
	case state.StateFailed:
		re.bus.Publish(events.Event{Type: events.EvtTaskFailed, Extra: map[string]any{
			"dag_id": key.DagID, "run_id": key.RunID, "task_id": key.TaskID, "error": req.Error,
		}})
	}

	w.WriteHeader(http.StatusNoContent)
}

func ti2RemoteConfig(ti *store.TaskInstance) map[string]any {
	return map[string]any{
		"operator": string(ti.Operator),
		"pool":     ti.Pool,
	}
}
