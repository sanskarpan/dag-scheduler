// Package api_test contains HTTP-level integration tests for every REST endpoint.
// Tests spin up a real Server (no mocks) via httptest.NewServer and verify
// status codes and response shapes.
package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"dag-scheduler/gateway"
	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/executor"
	"dag-scheduler/internal/queue"
	"dag-scheduler/internal/scheduler"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"
	"dag-scheduler/internal/xcom"
)

// ── Harness ──────────────────────────────────────────────────────────────────

type apiHarness struct {
	ts       *httptest.Server
	st       *store.MemoryStore
	registry *dag.Registry
	sched    *scheduler.Scheduler
	pools    *scheduler.PoolManager
	q        *queue.TaskQueue
	bus      *events.Bus
}

func newAPIHarness(t *testing.T) *apiHarness {
	t.Helper()

	bus := events.NewBus()
	registry := dag.NewRegistry()
	st := store.NewMemoryStore()
	xcomSt := xcom.NewMemoryXCom(bus)
	pools := scheduler.NewPoolManager(map[string]int{"default": 8}, bus)
	q := queue.NewTaskQueue(bus)
	schedCfg := scheduler.DefaultConfig()
	sched := scheduler.New(registry, st, q, pools, bus, schedCfg)
	workerReg := executor.NewWorkerRegistry(bus)
	remoteExec := executor.NewRemoteExecutor(workerReg, q, st, xcomSt, pools, bus)

	srv := gateway.NewServer(registry, st, xcomSt, bus, sched, pools, q, t.TempDir(), 0, workerReg, remoteExec)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	h := &apiHarness{ts: ts, st: st, registry: registry, sched: sched, pools: pools, q: q, bus: bus}
	h.registerTestDAG(t, "test-dag", `
dag_id: test-dag
start_date: "2024-01-01T00:00:00Z"
schedule: "@manual"
tasks:
  - task_id: t1
    operator: noop
  - task_id: t2
    operator: noop
    depends_on: [t1]
`)
	return h
}

func (h *apiHarness) registerTestDAG(t *testing.T, id, yaml string) {
	t.Helper()
	d, err := dag.ParseYAML([]byte(yaml))
	require.NoError(t, err)
	h.registry.Register(d)
}

func (h *apiHarness) url(path string) string {
	return h.ts.URL + path
}

func (h *apiHarness) do(t *testing.T, method, path string, body any) *http.Response {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, h.url(path), r)
	require.NoError(t, err)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func decodeJSON(t *testing.T, r *http.Response) map[string]any {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.NewDecoder(r.Body).Decode(&m))
	return m
}

func decodeJSONSlice(t *testing.T, r *http.Response) []any {
	t.Helper()
	var s []any
	require.NoError(t, json.NewDecoder(r.Body).Decode(&s))
	return s
}

// ── Health probes ─────────────────────────────────────────────────────────────

func TestHTTP_Healthz(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/healthz", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	body := decodeJSON(t, resp)
	assert.Equal(t, "ok", body["status"])
}

func TestHTTP_Readyz(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/readyz", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	body := decodeJSON(t, resp)
	assert.Equal(t, "ready", body["status"])
}

// ── DAGs ──────────────────────────────────────────────────────────────────────

func TestHTTP_ListDags(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/api/v1/dags", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	items := decodeJSONSlice(t, resp)
	assert.Len(t, items, 1)
	m := items[0].(map[string]any)
	assert.Equal(t, "test-dag", m["dag_id"])
}

func TestHTTP_GetDag_Found(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/api/v1/dags/test-dag", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestHTTP_GetDag_NotFound(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/api/v1/dags/nonexistent", nil)
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
	body := decodeJSON(t, resp)
	assert.Contains(t, body["error"], "dag not found")
}

func TestHTTP_GetDagGraph(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/api/v1/dags/test-dag/graph", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	body := decodeJSON(t, resp)
	assert.Contains(t, body, "nodes")
	assert.Contains(t, body, "edges")
	nodes := body["nodes"].([]any)
	assert.Len(t, nodes, 2)
}

func TestHTTP_PauseDag(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/pause", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	resp2 := h.do(t, http.MethodPost, "/api/v1/dags/nonexistent/pause", nil)
	assert.Equal(t, http.StatusNotFound, resp2.StatusCode)
}

func TestHTTP_UnpauseDag(t *testing.T) {
	h := newAPIHarness(t)
	h.do(t, http.MethodPost, "/api/v1/dags/test-dag/pause", nil)
	resp := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/unpause", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestHTTP_ValidateDag_Valid(t *testing.T) {
	h := newAPIHarness(t)
	yamlBody := `dag_id: valid-dag
start_date: "2024-01-01T00:00:00Z"
schedule: "@manual"
tasks:
  - task_id: t1
    operator: noop
`
	req, err := http.NewRequest(http.MethodPost, h.url("/api/v1/dags/validate"), strings.NewReader(yamlBody))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "text/x-yaml")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestHTTP_ValidateDag_Invalid(t *testing.T) {
	h := newAPIHarness(t)
	req, _ := http.NewRequest(http.MethodPost, h.url("/api/v1/dags/validate"), strings.NewReader("dag_id: [unclosed"))
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// ── Runs ──────────────────────────────────────────────────────────────────────

func TestHTTP_TriggerAndGetRun(t *testing.T) {
	h := newAPIHarness(t)

	// Trigger a run
	resp := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", map[string]any{})
	assert.Equal(t, http.StatusCreated, resp.StatusCode)
	run := decodeJSON(t, resp)
	runID, ok := run["RunID"].(string)
	require.True(t, ok, "RunID must be a string in the response")

	// Get the run back
	resp2 := h.do(t, http.MethodGet, fmt.Sprintf("/api/v1/dags/test-dag/runs/%s", runID), nil)
	assert.Equal(t, http.StatusOK, resp2.StatusCode)
	body := decodeJSON(t, resp2)
	assert.Contains(t, body, "run")
	assert.Contains(t, body, "tasks")
}

func TestHTTP_TriggerRun_UnknownDag(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodPost, "/api/v1/dags/no-such-dag/trigger", map[string]any{})
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestHTTP_ListRuns(t *testing.T) {
	h := newAPIHarness(t)
	h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", nil)
	resp := h.do(t, http.MethodGet, "/api/v1/dags/test-dag/runs", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	runs := decodeJSONSlice(t, resp)
	assert.GreaterOrEqual(t, len(runs), 1)
}

func TestHTTP_GetRun_NotFound(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/api/v1/dags/test-dag/runs/nonexistent-run", nil)
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestHTTP_ClearRun(t *testing.T) {
	h := newAPIHarness(t)
	trig := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", nil)
	run := decodeJSON(t, trig)
	runID := run["RunID"].(string)

	resp := h.do(t, http.MethodPost, fmt.Sprintf("/api/v1/dags/test-dag/runs/%s/clear", runID), nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	body := decodeJSON(t, resp)
	assert.Equal(t, "cleared", body["status"])
}

func TestHTTP_DeleteRun(t *testing.T) {
	h := newAPIHarness(t)
	trig := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", nil)
	run := decodeJSON(t, trig)
	runID := run["RunID"].(string)

	resp := h.do(t, http.MethodDelete, fmt.Sprintf("/api/v1/dags/test-dag/runs/%s", runID), nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	// Verify run state transitioned to failed
	getResp := h.do(t, http.MethodGet, fmt.Sprintf("/api/v1/dags/test-dag/runs/%s", runID), nil)
	assert.Equal(t, http.StatusOK, getResp.StatusCode)
	body := decodeJSON(t, getResp)
	r := body["run"].(map[string]any)
	assert.Equal(t, string(state.RunFailed), r["State"])
}

// ── Task instances ─────────────────────────────────────────────────────────────

func TestHTTP_GetTaskInstance(t *testing.T) {
	h := newAPIHarness(t)
	trig := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", nil)
	run := decodeJSON(t, trig)
	runID := run["RunID"].(string)

	resp := h.do(t, http.MethodGet, fmt.Sprintf("/api/v1/dags/test-dag/runs/%s/tasks/t1", runID), nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	ti := decodeJSON(t, resp)
	assert.Equal(t, "t1", ti["TaskID"])
}

func TestHTTP_GetTaskInstance_NotFound(t *testing.T) {
	h := newAPIHarness(t)
	trig := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", nil)
	run := decodeJSON(t, trig)
	runID := run["RunID"].(string)

	resp := h.do(t, http.MethodGet, fmt.Sprintf("/api/v1/dags/test-dag/runs/%s/tasks/nonexistent", runID), nil)
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestHTTP_MarkTask_Success(t *testing.T) {
	h := newAPIHarness(t)
	trig := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", nil)
	run := decodeJSON(t, trig)
	runID := run["RunID"].(string)

	resp := h.do(t, http.MethodPost,
		fmt.Sprintf("/api/v1/dags/test-dag/runs/%s/tasks/t1/mark", runID),
		map[string]string{"state": "success"})
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestHTTP_MarkTask_InvalidState(t *testing.T) {
	h := newAPIHarness(t)
	trig := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", nil)
	run := decodeJSON(t, trig)
	runID := run["RunID"].(string)

	resp := h.do(t, http.MethodPost,
		fmt.Sprintf("/api/v1/dags/test-dag/runs/%s/tasks/t1/mark", runID),
		map[string]string{"state": "invalid-state"})
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestHTTP_ClearTask(t *testing.T) {
	h := newAPIHarness(t)
	trig := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", nil)
	run := decodeJSON(t, trig)
	runID := run["RunID"].(string)

	// First mark t1 as success so it's in a terminal state
	h.do(t, http.MethodPost,
		fmt.Sprintf("/api/v1/dags/test-dag/runs/%s/tasks/t1/mark", runID),
		map[string]string{"state": "success"})

	resp := h.do(t, http.MethodPost,
		fmt.Sprintf("/api/v1/dags/test-dag/runs/%s/tasks/t1/clear", runID), nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	body := decodeJSON(t, resp)
	assert.Equal(t, "cleared", body["status"])
}

// ── Pools ──────────────────────────────────────────────────────────────────────

func TestHTTP_ListPools(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/api/v1/pools", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestHTTP_CreatePool(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodPost, "/api/v1/pools", map[string]any{
		"name":  "test-pool",
		"slots": 5,
	})
	assert.Equal(t, http.StatusCreated, resp.StatusCode)
}

func TestHTTP_CreatePool_InvalidBody(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodPost, "/api/v1/pools", map[string]any{
		"name":  "",
		"slots": 0,
	})
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// ── Workers ────────────────────────────────────────────────────────────────────

func TestHTTP_ListWorkers_Empty(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/api/v1/workers", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

// ── Dead Letter ───────────────────────────────────────────────────────────────

func TestHTTP_ListDeadLetter_Empty(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/api/v1/deadletter", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	items := decodeJSONSlice(t, resp)
	assert.Len(t, items, 0)
}

func TestHTTP_ReplayDeadLetter_NotFound(t *testing.T) {
	h := newAPIHarness(t)
	// First trigger a run to get a valid run ID.
	trigResp := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", map[string]any{})
	require.Equal(t, http.StatusCreated, trigResp.StatusCode)
	var run map[string]any
	json.NewDecoder(trigResp.Body).Decode(&run)
	trigResp.Body.Close()
	runID, _ := run["RunID"].(string)
	require.NotEmpty(t, runID)

	// Build a valid key from the real run/task (which is NOT in the dead letter queue)
	// and replay it — should get 404.
	key := fmt.Sprintf("test-dag/%s/t1/0", runID)
	req, err := http.NewRequest(http.MethodPost, h.url("/api/v1/deadletter/"+key+"/replay"), nil)
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func TestHTTP_ReplayDeadLetter_InvalidKey(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodPost, "/api/v1/deadletter/bad-key/replay", nil)
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// ── Metrics ───────────────────────────────────────────────────────────────────

func TestHTTP_GetMetrics(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/api/v1/metrics", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	body := decodeJSON(t, resp)
	assert.Contains(t, body, "queue_pending")
	assert.Contains(t, body, "queue_in_flight")
	assert.Contains(t, body, "running_tasks")
	assert.Contains(t, body, "active_runs")
	assert.Contains(t, body, "total_dags")
	assert.Contains(t, body, "pools")
}

// ── Scenarios ─────────────────────────────────────────────────────────────────

func TestHTTP_ListScenarios(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/api/v1/scenarios", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestHTTP_RunScenario_Unknown(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodPost, "/api/v1/scenarios/nonexistent/run", nil)
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// ── Auth middleware ───────────────────────────────────────────────────────────

func TestHTTP_Auth_MissingKey(t *testing.T) {
	bus := events.NewBus()
	registry := dag.NewRegistry()
	st := store.NewMemoryStore()
	xcomSt := xcom.NewMemoryXCom(bus)
	pools := scheduler.NewPoolManager(map[string]int{"default": 8}, bus)
	q := queue.NewTaskQueue(bus)
	sched := scheduler.New(registry, st, q, pools, bus, scheduler.DefaultConfig())
	workerReg := executor.NewWorkerRegistry(bus)
	remoteExec := executor.NewRemoteExecutor(workerReg, q, st, xcomSt, pools, bus)

	cfg := gateway.DefaultConfig()
	cfg.APIKey = "secret-key"
	srv := gateway.NewServerWithConfig(registry, st, xcomSt, bus, sched, pools, q, t.TempDir(), workerReg, remoteExec, cfg)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/api/v1/dags")
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}

func TestHTTP_Auth_ValidKey(t *testing.T) {
	bus := events.NewBus()
	registry := dag.NewRegistry()
	st := store.NewMemoryStore()
	xcomSt := xcom.NewMemoryXCom(bus)
	pools := scheduler.NewPoolManager(map[string]int{"default": 8}, bus)
	q := queue.NewTaskQueue(bus)
	sched := scheduler.New(registry, st, q, pools, bus, scheduler.DefaultConfig())
	workerReg := executor.NewWorkerRegistry(bus)
	remoteExec := executor.NewRemoteExecutor(workerReg, q, st, xcomSt, pools, bus)

	cfg := gateway.DefaultConfig()
	cfg.APIKey = "secret-key"
	srv := gateway.NewServerWithConfig(registry, st, xcomSt, bus, sched, pools, q, t.TempDir(), workerReg, remoteExec, cfg)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/dags", nil)
	req.Header.Set("X-API-Key", "secret-key")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestHTTP_Auth_BearerToken(t *testing.T) {
	bus := events.NewBus()
	registry := dag.NewRegistry()
	st := store.NewMemoryStore()
	xcomSt := xcom.NewMemoryXCom(bus)
	pools := scheduler.NewPoolManager(map[string]int{"default": 8}, bus)
	q := queue.NewTaskQueue(bus)
	sched := scheduler.New(registry, st, q, pools, bus, scheduler.DefaultConfig())
	workerReg := executor.NewWorkerRegistry(bus)
	remoteExec := executor.NewRemoteExecutor(workerReg, q, st, xcomSt, pools, bus)

	cfg := gateway.DefaultConfig()
	cfg.APIKey = "bearer-token"
	srv := gateway.NewServerWithConfig(registry, st, xcomSt, bus, sched, pools, q, t.TempDir(), workerReg, remoteExec, cfg)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/api/v1/dags", nil)
	req.Header.Set("Authorization", "Bearer bearer-token")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

// ── Rate limiting ─────────────────────────────────────────────────────────────

func TestHTTP_RateLimit(t *testing.T) {
	bus := events.NewBus()
	registry := dag.NewRegistry()
	st := store.NewMemoryStore()
	xcomSt := xcom.NewMemoryXCom(bus)
	pools := scheduler.NewPoolManager(map[string]int{"default": 8}, bus)
	q := queue.NewTaskQueue(bus)
	sched := scheduler.New(registry, st, q, pools, bus, scheduler.DefaultConfig())
	workerReg := executor.NewWorkerRegistry(bus)
	remoteExec := executor.NewRemoteExecutor(workerReg, q, st, xcomSt, pools, bus)

	cfg := gateway.DefaultConfig()
	cfg.RateRPS = 2
	cfg.RateBurst = 3
	srv := gateway.NewServerWithConfig(registry, st, xcomSt, bus, sched, pools, q, t.TempDir(), workerReg, remoteExec, cfg)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	var got429 bool
	for i := 0; i < 20; i++ {
		resp, err := http.Get(ts.URL + "/api/v1/dags")
		require.NoError(t, err)
		resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			got429 = true
			break
		}
	}
	assert.True(t, got429, "rate limiter should have triggered HTTP 429")
}

// ── Body size limit ───────────────────────────────────────────────────────────

func TestHTTP_BodySizeLimit(t *testing.T) {
	h := newAPIHarness(t)
	// Send a body larger than 1MB
	large := strings.Repeat("x", 2<<20)
	resp := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", large)
	// Expect 400 (body too large or decode failure)
	assert.True(t, resp.StatusCode == http.StatusBadRequest || resp.StatusCode == http.StatusRequestEntityTooLarge,
		"expected 400 or 413, got %d", resp.StatusCode)
}

// ── XCom ──────────────────────────────────────────────────────────────────────

func TestHTTP_GetXCom(t *testing.T) {
	h := newAPIHarness(t)
	trig := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", nil)
	run := decodeJSON(t, trig)
	runID := run["RunID"].(string)

	resp := h.do(t, http.MethodGet, fmt.Sprintf("/api/v1/dags/test-dag/runs/%s/xcom", runID), nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

// ── Backfill ──────────────────────────────────────────────────────────────────

func TestHTTP_Backfill_ValidRange(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/backfill", map[string]string{
		"start_date": "2024-01-01",
		"end_date":   "2024-01-03",
	})
	assert.Equal(t, http.StatusCreated, resp.StatusCode)
	body := decodeJSON(t, resp)
	assert.Equal(t, float64(3), body["count"])
}

func TestHTTP_Backfill_InvalidRange(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/backfill", map[string]string{
		"start_date": "2024-01-05",
		"end_date":   "2024-01-01",
	})
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestHTTP_Backfill_UnknownDag(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodPost, "/api/v1/dags/unknown/backfill", map[string]string{
		"start_date": "2024-01-01",
		"end_date":   "2024-01-01",
	})
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
}

// ── Request ID propagation ────────────────────────────────────────────────────

func TestHTTP_RequestIDPropagated(t *testing.T) {
	h := newAPIHarness(t)
	req, _ := http.NewRequest(http.MethodGet, h.url("/api/v1/dags"), nil)
	req.Header.Set("X-Request-ID", "my-trace-id-123")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, "my-trace-id-123", resp.Header.Get("X-Request-ID"))
}

func TestHTTP_RequestIDGeneratedWhenAbsent(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodGet, "/api/v1/dags", nil)
	assert.NotEmpty(t, resp.Header.Get("X-Request-ID"))
}

// ── CORS ──────────────────────────────────────────────────────────────────────

func TestHTTP_CORSPreflight(t *testing.T) {
	// Use a server explicitly configured with CORS enabled.
	bus := events.NewBus()
	registry := dag.NewRegistry()
	st := store.NewMemoryStore()
	xcomSt := xcom.NewMemoryXCom(bus)
	pools := scheduler.NewPoolManager(map[string]int{"default": 8}, bus)
	q := queue.NewTaskQueue(bus)
	sched := scheduler.New(registry, st, q, pools, bus, scheduler.DefaultConfig())
	workerReg := executor.NewWorkerRegistry(bus)
	remoteExec := executor.NewRemoteExecutor(workerReg, q, st, xcomSt, pools, bus)
	cfg := gateway.DefaultConfig()
	cfg.CORSOrigin = "http://localhost:3000"
	srv := gateway.NewServerWithConfig(registry, st, xcomSt, bus, sched, pools, q, t.TempDir(), workerReg, remoteExec, cfg)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	req, _ := http.NewRequest(http.MethodOptions, ts.URL+"/api/v1/dags", nil)
	req.Header.Set("Origin", "http://localhost:3000")
	req.Header.Set("Access-Control-Request-Method", "GET")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusNoContent, resp.StatusCode)
	assert.NotEmpty(t, resp.Header.Get("Access-Control-Allow-Origin"))
}

// ── SQLite store integration ──────────────────────────────────────────────────

func TestHTTP_SQLiteStore_TriggerAndPersist(t *testing.T) {
	tmpDB := t.TempDir() + "/test.db"
	sqliteSt, err := store.NewSQLiteStore(tmpDB)
	require.NoError(t, err)
	defer sqliteSt.Close()

	bus := events.NewBus()
	registry := dag.NewRegistry()
	d, _ := dag.ParseYAML([]byte(`dag_id: sqlite-dag
start_date: "2024-01-01T00:00:00Z"
schedule: "@manual"
tasks:
  - task_id: t1
    operator: noop
`))
	registry.Register(d)

	xcomSt := xcom.NewMemoryXCom(bus)
	pools := scheduler.NewPoolManager(map[string]int{"default": 8}, bus)
	q := queue.NewTaskQueue(bus)
	sched := scheduler.New(registry, sqliteSt, q, pools, bus, scheduler.DefaultConfig())
	workerReg := executor.NewWorkerRegistry(bus)
	remoteExec := executor.NewRemoteExecutor(workerReg, q, sqliteSt, xcomSt, pools, bus)
	srv := gateway.NewServer(registry, sqliteSt, xcomSt, bus, sched, pools, q, t.TempDir(), 0, workerReg, remoteExec)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Trigger a run
	resp, err := http.Post(ts.URL+"/api/v1/dags/sqlite-dag/trigger", "application/json",
		bytes.NewBufferString(`{}`))
	require.NoError(t, err)
	defer resp.Body.Close()
	bodyBytes, _ := io.ReadAll(resp.Body)
	require.Equalf(t, http.StatusCreated, resp.StatusCode, "body: %s", bodyBytes)

	var run map[string]any
	json.Unmarshal(bodyBytes, &run)
	runIDVal, _ := run["RunID"].(string)
	runID := runIDVal
	require.NotEmpty(t, runID, "run ID should be non-empty, got: %v", run)

	// Verify the run is persisted in SQLite
	ctx := context.Background()
	stored, err := sqliteSt.GetDagRun(ctx, "sqlite-dag", runID)
	require.NoError(t, err)
	assert.Equal(t, "sqlite-dag", stored.DagID)

	// Verify task instances were created
	tis, err := sqliteSt.ListTaskInstances(ctx, "sqlite-dag", runID)
	require.NoError(t, err)
	assert.Len(t, tis, 1)
	assert.Equal(t, "t1", tis[0].TaskID)
}

// ── Helper: expose Handler for tests ─────────────────────────────────────────
// Handler returns the http.Handler for testing without calling Run.

// We need to expose the router. Add a thin accessor.
func (h *apiHarness) _ () {}

// ── Reload endpoint ───────────────────────────────────────────────────────────

func TestHTTP_ReloadDags(t *testing.T) {
	h := newAPIHarness(t)
	resp := h.do(t, http.MethodPost, "/api/v1/dags/reload", nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)
}

// ── Logs endpoint ─────────────────────────────────────────────────────────────

func TestHTTP_GetTaskLogs(t *testing.T) {
	h := newAPIHarness(t)
	trig := h.do(t, http.MethodPost, "/api/v1/dags/test-dag/trigger", nil)
	run := decodeJSON(t, trig)
	runID := run["RunID"].(string)

	// Append a log line directly
	ctx := context.Background()
	key := store.TaskInstanceKey{DagID: "test-dag", RunID: runID, TaskID: "t1"}
	h.st.AppendLog(ctx, key, "hello world")

	resp := h.do(t, http.MethodGet,
		fmt.Sprintf("/api/v1/dags/test-dag/runs/%s/tasks/t1/logs", runID), nil)
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	var lines []string
	json.NewDecoder(resp.Body).Decode(&lines)
	assert.Contains(t, lines, "hello world")
}

func init() {
	// Ensure unused import is used
	_ = time.Now
}
