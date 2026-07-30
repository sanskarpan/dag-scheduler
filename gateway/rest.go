package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/simulation"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"
)

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func (s *Server) listDags(w http.ResponseWriter, r *http.Request) {
	dags := s.registry.All()
	type dagSummary struct {
		DagID       string   `json:"dag_id"`
		Description string   `json:"description"`
		Schedule    string   `json:"schedule"`
		Paused      bool     `json:"paused"`
		Tags        []string `json:"tags"`
	}
	out := make([]dagSummary, 0, len(dags))
	for _, d := range dags {
		out = append(out, dagSummary{
			DagID:       d.DagID,
			Description: d.Description,
			Schedule:    d.Schedule,
			Paused:      s.registry.IsPaused(d.DagID),
			Tags:        d.Tags,
		})
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) getDag(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	d, ok := s.registry.Get(dagID)
	if !ok {
		writeError(w, http.StatusNotFound, "dag not found")
		return
	}
	writeJSON(w, http.StatusOK, d)
}

type graphNode struct {
	ID          string `json:"id"`
	Type        string `json:"type"`
	Operator    string `json:"operator"`
	TriggerRule string `json:"trigger_rule"`
	State       string `json:"state,omitempty"`
}

type graphEdge struct {
	Source string `json:"source"`
	Target string `json:"target"`
}

func (s *Server) getDagGraph(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	runID := r.URL.Query().Get("run_id")
	d, ok := s.registry.Get(dagID)
	if !ok {
		writeError(w, http.StatusNotFound, "dag not found")
		return
	}

	stateMap := map[string]string{}
	if runID != "" {
		tis, _ := s.store.ListTaskInstances(r.Context(), dagID, runID)
		for _, ti := range tis {
			stateMap[ti.TaskID] = string(ti.State)
		}
	}

	nodes := make([]graphNode, 0, len(d.Tasks))
	for _, t := range d.Tasks {
		nodes = append(nodes, graphNode{
			ID:          t.TaskID,
			Type:        "task",
			Operator:    string(t.Operator),
			TriggerRule: string(t.TriggerRule),
			State:       stateMap[t.TaskID],
		})
	}

	var edges []graphEdge
	for _, t := range d.Tasks {
		for _, up := range t.DependsOn {
			edges = append(edges, graphEdge{Source: up, Target: t.TaskID})
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{"nodes": nodes, "edges": edges})
}

func (s *Server) triggerRun(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil && err.Error() != "EOF" {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	run, err := s.sched.TriggerRun(r.Context(), dagID, body)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, run)
}

func (s *Server) pauseDag(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	// Bug 16: must use SetPaused (registry lock) instead of d.Paused = true
	// to avoid a data race with the scheduler goroutine.
	if !s.registry.SetPaused(dagID, true) {
		writeError(w, http.StatusNotFound, "dag not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"paused": true})
}

func (s *Server) unpauseDag(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	if !s.registry.SetPaused(dagID, false) {
		writeError(w, http.StatusNotFound, "dag not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"paused": false})
}

func (s *Server) validateDag(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	_, parseErr := dag.ParseYAML(body)
	if parseErr != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": parseErr.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "valid"})
}

func (s *Server) reloadDags(w http.ResponseWriter, r *http.Request) {
	if s.dagDir == "" {
		writeJSON(w, http.StatusOK, map[string]string{"status": "reloaded", "note": "no dag_dir configured"})
		return
	}
	if err := s.registry.Reload(s.dagDir); err != nil {
		writeError(w, http.StatusInternalServerError, fmt.Sprintf("reload failed: %v", err))
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "reloaded", "dag_dir": s.dagDir})
}

func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	limitStr := r.URL.Query().Get("limit")
	limit := 50
	if limitStr != "" {
		if n, err := strconv.Atoi(limitStr); err == nil {
			limit = n
		}
	}
	runs, err := s.store.ListDagRuns(r.Context(), dagID, limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, runs)
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	runID := chi.URLParam(r, "runId")
	run, err := s.store.GetDagRun(r.Context(), dagID, runID)
	if err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	tis, _ := s.store.ListTaskInstances(r.Context(), dagID, runID)
	writeJSON(w, http.StatusOK, map[string]any{"run": run, "tasks": tis})
}

// clearRun resets all task instances for a run back to StateNone so the
// scheduler will re-evaluate and re-execute them. The run state is also reset
// to RunRunning so it remains in the active set.
func (s *Server) clearRun(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	runID := chi.URLParam(r, "runId")

	if _, err := s.store.GetDagRun(r.Context(), dagID, runID); err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	if err := s.store.ResetTaskInstances(r.Context(), dagID, runID); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	// Restore the run to running so the scheduler picks it up again.
	if err := s.store.UpdateDagRunState(r.Context(), dagID, runID, state.RunRunning); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "cleared"})
}

// deleteRun marks the run as failed and stops processing it. All non-terminal
// task instances are transitioned to StateFailed so the scheduler will not
// attempt to start or retry them. The store does not physically remove entries
// so history is preserved.
func (s *Server) deleteRun(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	runID := chi.URLParam(r, "runId")

	if _, err := s.store.GetDagRun(r.Context(), dagID, runID); err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	// Cancel all non-terminal task instances so the scheduler stops processing them.
	tis, _ := s.store.ListTaskInstances(r.Context(), dagID, runID)
	for _, ti := range tis {
		if !ti.State.IsTerminal() {
			_ = s.store.TransitionTask(r.Context(), ti.Key(), state.StateFailed, "run deleted")
		}
	}

	if err := s.store.UpdateDagRunState(r.Context(), dagID, runID, state.RunFailed); err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
}

func (s *Server) getTaskInstance(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	runID := chi.URLParam(r, "runId")
	taskID := chi.URLParam(r, "taskId")

	tis, _ := s.store.ListTaskInstances(r.Context(), dagID, runID)
	for _, ti := range tis {
		if ti.TaskID == taskID {
			writeJSON(w, http.StatusOK, ti)
			return
		}
	}
	writeError(w, http.StatusNotFound, "task instance not found")
}

func (s *Server) getTaskLogs(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	runID := chi.URLParam(r, "runId")
	taskID := chi.URLParam(r, "taskId")

	tis, _ := s.store.ListTaskInstances(r.Context(), dagID, runID)
	for _, ti := range tis {
		if ti.TaskID == taskID {
			logs, _ := s.store.GetLogs(r.Context(), ti.Key())
			writeJSON(w, http.StatusOK, logs)
			return
		}
	}
	writeJSON(w, http.StatusOK, []string{})
}

// clearTask resets a single task instance back to StateNone so the scheduler
// will re-evaluate and re-execute only that task. The run state is also reset
// to RunRunning so it remains in the active set.
func (s *Server) clearTask(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	runID := chi.URLParam(r, "runId")
	taskID := chi.URLParam(r, "taskId")

	tis, err := s.store.ListTaskInstances(r.Context(), dagID, runID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	for _, ti := range tis {
		if ti.TaskID == taskID {
			if err := s.store.ResetTaskInstance(r.Context(), ti.Key()); err != nil {
				writeError(w, http.StatusInternalServerError, err.Error())
				return
			}
			// Ensure the run is still active so the scheduler processes it.
			_ = s.store.UpdateDagRunState(r.Context(), dagID, runID, state.RunRunning)
			writeJSON(w, http.StatusOK, map[string]string{"status": "cleared", "task_id": taskID})
			return
		}
	}
	writeError(w, http.StatusNotFound, "task instance not found")
}

func (s *Server) markTask(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	runID := chi.URLParam(r, "runId")
	taskID := chi.URLParam(r, "taskId")

	var body struct {
		State string `json:"state"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	tis, _ := s.store.ListTaskInstances(r.Context(), dagID, runID)
	for _, ti := range tis {
		if ti.TaskID == taskID {
			// Bug 6: silently overwrote terminal tasks — reject to prevent
			// the state machine from receiving invalid transitions.
			if ti.State.IsTerminal() {
				writeError(w, http.StatusConflict,
					fmt.Sprintf("task is already in terminal state %s", ti.State))
				return
			}
			var newState state.TaskState
			switch body.State {
			case "success":
				newState = state.StateSuccess
			case "failed":
				newState = state.StateFailed
			case "skipped":
				newState = state.StateSkipped
			default:
				writeError(w, http.StatusBadRequest, "invalid state")
				return
			}
			if err := s.store.TransitionTask(r.Context(), ti.Key(), newState, "manually marked"); err != nil {
				writeError(w, http.StatusConflict, err.Error())
				return
			}
			writeJSON(w, http.StatusOK, map[string]string{"status": "marked"})
			return
		}
	}
	writeError(w, http.StatusNotFound, "task not found")
}

func (s *Server) getXCom(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")
	runID := chi.URLParam(r, "runId")
	tis, _ := s.store.ListTaskInstances(r.Context(), dagID, runID)
	result := map[string]map[string][]byte{}
	for _, ti := range tis {
		vals, _ := s.xcomSt.PullAll(r.Context(), dagID, runID, ti.TaskID)
		if len(vals) > 0 {
			result[ti.TaskID] = vals
		}
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) listWorkers(w http.ResponseWriter, r *http.Request) {
	if s.workerReg == nil {
		writeJSON(w, http.StatusOK, []any{})
		return
	}
	writeJSON(w, http.StatusOK, s.workerReg.List())
}

func (s *Server) listPools(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.pools.Stats())
}

func (s *Server) createPool(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name  string `json:"name"`
		Slots int    `json:"slots"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if body.Name == "" || body.Slots <= 0 {
		writeError(w, http.StatusBadRequest, "name and positive slots required")
		return
	}
	s.pools.Upsert(body.Name, body.Slots)
	writeJSON(w, http.StatusCreated, body)
}

func (s *Server) listDeadLetter(w http.ResponseWriter, r *http.Request) {
	entries, _ := s.store.ListDeadLetter(r.Context())
	writeJSON(w, http.StatusOK, entries)
}

// replayDeadLetter removes an entry from the dead-letter queue and re-schedules
// the task so the scheduler will pick it up again.
func (s *Server) replayDeadLetter(w http.ResponseWriter, r *http.Request) {
	keyStr := chi.URLParam(r, "key")
	key, err := store.ParseTaskInstanceKey(keyStr)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid key: %v", err))
		return
	}

	if err := s.store.ReplayDeadLetter(r.Context(), key); err != nil {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}

	// Bug 7: TransitionTask(failed→scheduled) is rejected by the state machine.
	// Use ResetTaskInstance which unconditionally resets the row to StateNone
	// so the scheduler will re-evaluate and re-queue the task.
	tis, _ := s.store.ListTaskInstances(r.Context(), key.DagID, key.RunID)
	for _, ti := range tis {
		if ti.TaskID == key.TaskID {
			_ = s.store.ResetTaskInstance(r.Context(), ti.Key())
			break
		}
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "replayed", "key": keyStr})
}

// getMetrics returns live queue depth, pool utilisation, and run counts.
func (s *Server) getMetrics(w http.ResponseWriter, r *http.Request) {
	pending, inFlight := s.queue.Depth()
	running := s.store.CountRunningOrQueued(r.Context())
	activeRuns, _ := s.store.ListActiveDagRuns(r.Context())
	totalDags := len(s.registry.All())

	writeJSON(w, http.StatusOK, map[string]any{
		"queue_pending":   pending,
		"queue_in_flight": inFlight,
		"running_tasks":   running,
		"active_runs":     len(activeRuns),
		"total_dags":      totalDags,
		"pools":           s.pools.Stats(),
	})
}

func (s *Server) listScenarios(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, simulation.Scenarios)
}

// runScenario triggers a demo scenario DAG run via the ScenarioRunner.
func (s *Server) runScenario(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	if s.scenarioRunner == nil {
		writeError(w, http.StatusServiceUnavailable, "scenario runner not initialised")
		return
	}
	run, err := s.scenarioRunner.Run(r.Context(), name)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, run)
}

// backfill creates multiple DAG runs for a date range (inclusive, one per day).
func (s *Server) backfill(w http.ResponseWriter, r *http.Request) {
	dagID := chi.URLParam(r, "dagId")

	var body struct {
		StartDate string `json:"start_date"`
		EndDate   string `json:"end_date"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	d, ok := s.registry.Get(dagID)
	if !ok {
		writeError(w, http.StatusNotFound, "dag not found")
		return
	}

	start, err := time.Parse("2006-01-02", body.StartDate)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid start_date: %v", err))
		return
	}
	end, err := time.Parse("2006-01-02", body.EndDate)
	if err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid end_date: %v", err))
		return
	}
	if end.Before(start) {
		writeError(w, http.StatusBadRequest, "end_date must be >= start_date")
		return
	}

	var runs []*store.DagRun
	for cur := start; !cur.After(end); cur = cur.AddDate(0, 0, 1) {
		logical := cur.UTC()
		run := &store.DagRun{
			RunID:       fmt.Sprintf("backfill__%s__%s", logical.Format("2006-01-02"), uuid.New().String()[:8]),
			DagID:       dagID,
			LogicalDate: logical,
			State:       state.RunRunning,
			RunType:     store.RunTypeBackfill,
			StartedAt:   time.Now().UTC(),
			Conf:        map[string]any{"backfill": true},
		}
		if err := s.store.CreateDagRun(r.Context(), run); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if err := s.store.CreateTaskInstances(r.Context(), run, d); err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		runs = append(runs, run)
	}

	writeJSON(w, http.StatusCreated, map[string]any{
		"status": "created",
		"count":  len(runs),
		"runs":   runs,
	})
}
