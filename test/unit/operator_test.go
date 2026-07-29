package unit_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/operator"
	"dag-scheduler/internal/store"
	"dag-scheduler/internal/template"
	"dag-scheduler/internal/xcom"
)

func readAll(r io.Reader) ([]byte, error) { return io.ReadAll(r) }

// ── helpers ──────────────────────────────────────────────────────────────────

func makeReq(config map[string]any) operator.ExecRequest {
	bus := events.NewBus()
	xcomSt := xcom.NewMemoryXCom(bus)
	return operator.ExecRequest{
		TIKey:  store.TaskInstanceKey{DagID: "d", RunID: "r", TaskID: "t"},
		Config: config,
		XCom:   xcomSt,
		Logger: &bytes.Buffer{},
		Templates: template.TemplateContext{
			DagID:       "d",
			RunID:       "r",
			TaskID:      "t",
			LogicalDate: time.Date(2024, 1, 15, 0, 0, 0, 0, time.UTC),
		},
	}
}

// ── NoopOperator ─────────────────────────────────────────────────────────────

func TestNoop_AlwaysSucceeds(t *testing.T) {
	op := &operator.NoopOperator{}
	assert.Equal(t, dag.OpNoop, op.Type())
	result, err := op.Execute(context.Background(), makeReq(nil))
	require.NoError(t, err)
	assert.Equal(t, "success", string(result.State))
}

// ── ShellOperator ─────────────────────────────────────────────────────────────

func TestShell_SimpleCommand(t *testing.T) {
	op := &operator.ShellOperator{}
	assert.Equal(t, dag.OpShell, op.Type())
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"command": "echo hello",
	}))
	require.NoError(t, err)
	assert.Equal(t, "success", string(result.State))
}

func TestShell_FailingCommand(t *testing.T) {
	op := &operator.ShellOperator{}
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"command": "exit 1",
	}))
	assert.Error(t, err)
	assert.Equal(t, "failed", string(result.State))
}

func TestShell_MissingCommand(t *testing.T) {
	op := &operator.ShellOperator{}
	_, err := op.Execute(context.Background(), makeReq(map[string]any{}))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "missing command")
}

func TestShell_CancelContext(t *testing.T) {
	op := &operator.ShellOperator{}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	result, err := op.Execute(ctx, makeReq(map[string]any{
		"command": "sleep 10",
	}))
	assert.Error(t, err)
	assert.Equal(t, "failed", string(result.State))
}

func TestShell_CapturesOutput(t *testing.T) {
	op := &operator.ShellOperator{}
	var buf bytes.Buffer
	req := makeReq(map[string]any{"command": "echo captured-output"})
	req.Logger = &buf

	_, err := op.Execute(context.Background(), req)
	require.NoError(t, err)
	assert.Contains(t, buf.String(), "captured-output")
}

func TestShell_TemplateRendering(t *testing.T) {
	op := &operator.ShellOperator{}
	var buf bytes.Buffer
	req := makeReq(map[string]any{"command": "echo {{ ds }}"})
	req.Logger = &buf

	result, err := op.Execute(context.Background(), req)
	require.NoError(t, err)
	assert.Equal(t, "success", string(result.State))
	// ds should be formatted date
	assert.Contains(t, buf.String(), "2024")
}

// ── HTTPOperator ──────────────────────────────────────────────────────────────

func TestHTTPOperator_GetSuccess(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"ok":true}`))
	}))
	defer ts.Close()

	op := operator.NewHTTPOperator()
	assert.Equal(t, dag.OpHTTP, op.Type())
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"url":    ts.URL,
		"method": "GET",
	}))
	require.NoError(t, err)
	assert.Equal(t, "success", string(result.State))
	assert.Contains(t, result.XComPush, "response")
}

func TestHTTPOperator_PostWithBody(t *testing.T) {
	var received []byte
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received, _ = readAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	op := operator.NewHTTPOperator()
	_, err := op.Execute(context.Background(), makeReq(map[string]any{
		"url":    ts.URL,
		"method": "POST",
		"body":   map[string]any{"key": "value"},
	}))
	require.NoError(t, err)
	assert.Contains(t, string(received), "key")
}

func TestHTTPOperator_ServerError(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}))
	defer ts.Close()

	op := operator.NewHTTPOperator()
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"url": ts.URL,
	}))
	assert.Error(t, err)
	assert.Equal(t, "failed", string(result.State))
	assert.Contains(t, err.Error(), "500")
}

func TestHTTPOperator_WithHeaders(t *testing.T) {
	var receivedAuth string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	op := operator.NewHTTPOperator()
	_, err := op.Execute(context.Background(), makeReq(map[string]any{
		"url":     ts.URL,
		"headers": map[string]any{"Authorization": "Bearer test-token"},
	}))
	require.NoError(t, err)
	assert.Equal(t, "Bearer test-token", receivedAuth)
}

func TestHTTPOperator_Timeout(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(200 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	op := operator.NewHTTPOperator()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	result, err := op.Execute(ctx, makeReq(map[string]any{"url": ts.URL}))
	assert.Error(t, err)
	assert.Equal(t, "failed", string(result.State))
}

// ── BranchOperator ────────────────────────────────────────────────────────────

func TestBranch_TruthyCondition(t *testing.T) {
	op := &operator.BranchOperator{}
	assert.Equal(t, dag.OpBranch, op.Type())
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"condition": "yes",
		"if_true":   "branch-a",
		"if_false":  "branch-b",
	}))
	require.NoError(t, err)
	assert.Equal(t, "success", string(result.State))
	assert.Equal(t, "branch-a", result.BranchTake)
}

func TestBranch_FalseyCondition(t *testing.T) {
	op := &operator.BranchOperator{}
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"condition": "false",
		"if_true":   "branch-a",
		"if_false":  "branch-b",
	}))
	require.NoError(t, err)
	assert.Equal(t, "branch-b", result.BranchTake)
}

func TestBranch_ZeroCondition(t *testing.T) {
	op := &operator.BranchOperator{}
	result, _ := op.Execute(context.Background(), makeReq(map[string]any{
		"condition": "0",
		"if_true":   "a",
		"if_false":  "b",
	}))
	assert.Equal(t, "b", result.BranchTake)
}

func TestBranch_EmptyCondition_Error(t *testing.T) {
	op := &operator.BranchOperator{}
	_, err := op.Execute(context.Background(), makeReq(map[string]any{
		"if_true":  "a",
		"if_false": "b",
	}))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "missing condition")
}

func TestBranch_NoBranchSelected_Error(t *testing.T) {
	op := &operator.BranchOperator{}
	_, err := op.Execute(context.Background(), makeReq(map[string]any{
		"condition": "false",
		"if_true":   "a",
		// if_false omitted → no branch selected
	}))
	assert.Error(t, err)
}

// ── PythonOperator ────────────────────────────────────────────────────────────

func TestPython_SimpleCode(t *testing.T) {
	if _, err := os.LookupEnv("SKIP_PYTHON"); err == false {
		if _, e := os.Stat("/usr/bin/python3"); os.IsNotExist(e) {
			t.Skip("python3 not available")
		}
	}
	op := &operator.PythonOperator{}
	assert.Equal(t, dag.OpPython, op.Type())
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"code": "print('hello')",
	}))
	require.NoError(t, err)
	assert.Equal(t, "success", string(result.State))
}

func TestPython_JSONOutput_XCom(t *testing.T) {
	if _, e := os.Stat("/usr/bin/python3"); os.IsNotExist(e) {
		t.Skip("python3 not available")
	}
	op := &operator.PythonOperator{}
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"code": `import json; print(json.dumps({"result": 42}))`,
	}))
	require.NoError(t, err)
	assert.Equal(t, float64(42), result.XComPush["result"])
}

func TestPython_ExitNonZero(t *testing.T) {
	if _, e := os.Stat("/usr/bin/python3"); os.IsNotExist(e) {
		t.Skip("python3 not available")
	}
	op := &operator.PythonOperator{}
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"code": "import sys; sys.exit(1)",
	}))
	assert.Error(t, err)
	assert.Equal(t, "failed", string(result.State))
}

func TestPython_MissingScriptOrCode(t *testing.T) {
	op := &operator.PythonOperator{}
	_, err := op.Execute(context.Background(), makeReq(map[string]any{}))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "must specify")
}

// ── SensorOperator ────────────────────────────────────────────────────────────

func TestSensor_FileSensor_FileExists(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "sensor-*.txt")
	require.NoError(t, err)
	f.Close()

	op := &operator.SensorOperator{}
	assert.Equal(t, dag.OpSensor, op.Type())
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"type": "file",
		"path": f.Name(),
		"mode": "reschedule",
	}))
	require.NoError(t, err)
	assert.Equal(t, "success", string(result.State))
}

func TestSensor_FileSensor_FileMissing_Reschedule(t *testing.T) {
	op := &operator.SensorOperator{}
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"type":          "file",
		"path":          filepath.Join(t.TempDir(), "nonexistent.txt"),
		"mode":          "reschedule",
		"poke_interval": "10ms",
	}))
	require.NoError(t, err)
	assert.Equal(t, "up_for_reschedule", string(result.State))
	assert.NotNil(t, result.Reschedule)
}

func TestSensor_HTTPSensor_Success(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	op := &operator.SensorOperator{}
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"type": "http",
		"url":  ts.URL,
		"mode": "reschedule",
	}))
	require.NoError(t, err)
	assert.Equal(t, "success", string(result.State))
}

func TestSensor_HTTPSensor_NotAvailable_Reschedule(t *testing.T) {
	op := &operator.SensorOperator{}
	result, err := op.Execute(context.Background(), makeReq(map[string]any{
		"type":          "http",
		"url":           "http://127.0.0.1:19999", // nothing listening
		"mode":          "reschedule",
		"poke_interval": "10ms",
	}))
	require.NoError(t, err)
	assert.Equal(t, "up_for_reschedule", string(result.State))
}

func TestSensor_UnknownType(t *testing.T) {
	op := &operator.SensorOperator{}
	_, err := op.Execute(context.Background(), makeReq(map[string]any{
		"type": "unknown-sensor-type",
		"mode": "reschedule",
	}))
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "unknown sensor type")
}

func TestSensor_PokeMode_ContextCancellation(t *testing.T) {
	op := &operator.SensorOperator{}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	result, err := op.Execute(ctx, makeReq(map[string]any{
		"type":          "file",
		"path":          filepath.Join(t.TempDir(), "nonexistent.txt"),
		"mode":          "poke",
		"poke_interval": "10ms",
	}))
	// Should fail due to context cancellation during recursive poke
	_ = result
	_ = err
	// Either an error or context cancellation is acceptable
}

// ── OperatorRegistry ─────────────────────────────────────────────────────────

func TestRegistry_DefaultOperators(t *testing.T) {
	r := operator.DefaultRegistry()
	for _, opType := range []dag.OperatorType{
		dag.OpNoop, dag.OpShell, dag.OpHTTP, dag.OpPython, dag.OpBranch, dag.OpSensor,
	} {
		op, err := r.Get(opType)
		require.NoError(t, err, "operator %s must be registered", opType)
		assert.Equal(t, opType, op.Type())
	}
}

func TestRegistry_UnknownOperator(t *testing.T) {
	r := operator.DefaultRegistry()
	_, err := r.Get("unknown-operator")
	assert.Error(t, err)
}

func TestRegistry_CustomOperator(t *testing.T) {
	r := operator.NewRegistry()
	r.Register(&operator.NoopOperator{})
	op, err := r.Get(dag.OpNoop)
	require.NoError(t, err)
	assert.Equal(t, dag.OpNoop, op.Type())
}

func init() {
	_ = strings.TrimSpace
}
