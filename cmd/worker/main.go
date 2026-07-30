package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/events"
	"dag-scheduler/internal/operator"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"
	"dag-scheduler/internal/template"
	"dag-scheduler/internal/xcom"
)

var (
	serverURL string
	logger    *slog.Logger
)

func main() {
	workerID := flag.String("worker-id", "worker-1", "unique worker ID")
	capacity := flag.Int("capacity", 4, "max concurrent tasks")
	server := flag.String("server", "http://localhost:8080", "scheduler server URL")
	logFmt := flag.String("log-format", "text", "log format: text|json")
	flag.Parse()

	serverURL = *server

	// Structured logging
	var handler slog.Handler
	if *logFmt == "json" {
		handler = slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})
	} else {
		handler = slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo})
	}
	logger = slog.New(handler)
	slog.SetDefault(logger)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// Build operator registry — same set as the server-side local executor.
	ops := operator.DefaultRegistry()

	// Minimal in-process XCom reader (worker doesn't persist XCom cross-run,
	// but needs the interface to pass into operators).
	bus := events.NewBus()
	xcomSt := xcom.NewMemoryXCom(bus)

	if err := register(*workerID, *capacity); err != nil {
		log.Fatalf("register: %v", err)
	}
	defer deregister(*workerID)

	logger.Info("worker registered", "worker_id", *workerID, "capacity", *capacity, "server", *server)

	var wg sync.WaitGroup
	sem := make(chan struct{}, *capacity)

	claimTick := time.NewTicker(200 * time.Millisecond)
	defer claimTick.Stop()
	hbTick := time.NewTicker(10 * time.Second)
	defer hbTick.Stop()

	var mu sync.Mutex
	activeTasks := 0

	for {
		select {
		case <-ctx.Done():
			drain(*workerID)
			wg.Wait()
			return

		case <-hbTick.C:
			mu.Lock()
			n := activeTasks
			mu.Unlock()
			if err := heartbeat(*workerID, n); err != nil {
				logger.Warn("heartbeat failed", "err", err)
			}

		case <-claimTick.C:
			select {
			case sem <- struct{}{}:
			default:
				continue
			}
			task, ok := claimTask(*workerID)
			if !ok {
				<-sem
				continue
			}
			mu.Lock()
			activeTasks++
			mu.Unlock()

			wg.Add(1)
			go func(taskPayload map[string]any) {
				defer func() {
					<-sem
					mu.Lock()
					activeTasks--
					mu.Unlock()
					wg.Done()
				}()

				key := extractKey(taskPayload)
				execState, errMsg := runTask(ctx, taskPayload, ops, xcomSt)
				logger.Info("task completed", "key", key, "state", execState, "err", errMsg)

				if key != "" {
					if err := completeTask(*workerID, key, execState, errMsg); err != nil {
						logger.Error("complete task failed", "key", key, "err", err)
					}
				}
			}(task)
		}
	}
}

// runTask dispatches the task to the correct operator and executes it.
func runTask(ctx context.Context, task map[string]any, ops *operator.Registry, xcomSt xcom.XComStoreReader) (string, string) {
	ti, ok := task["task_instance"].(map[string]any)
	if !ok {
		return string(state.StateFailed), "invalid task payload: missing task_instance"
	}

	opType := dag.OperatorType(stringField(ti, "Operator"))
	if opType == "" {
		opType = dag.OpNoop
	}

	op, err := ops.Get(opType)
	if err != nil {
		return string(state.StateFailed), fmt.Sprintf("operator not found: %v", err)
	}

	config := map[string]any{}
	if cfg, ok := task["config"].(map[string]any); ok {
		config = cfg
	}

	dagID := stringField(ti, "DagID")
	runID := stringField(ti, "RunID")
	taskID := stringField(ti, "TaskID")
	tryNum := int(floatField(ti, "TryNumber"))

	tiKey := store.TaskInstanceKey{
		DagID:     dagID,
		RunID:     runID,
		TaskID:    taskID,
		TryNumber: tryNum,
	}

	// Log writer: streams to stderr with structured prefix.
	logW := &slogWriter{logger: logger.With("task", tiKey.String())}

	// Bug 52: LogicalDate must come from the task_instance payload, not time.Now().
	// Using time.Now() causes {{ ds }} template variables to render the worker
	// clock time instead of the DAG's scheduled logical date.
	logicalDate := time.Now().UTC()
	if ldStr, ok := ti["LogicalDate"].(string); ok && ldStr != "" {
		if t, err := time.Parse(time.RFC3339Nano, ldStr); err == nil {
			logicalDate = t
		}
	}

	tmplCtx := template.TemplateContext{
		DagID:       dagID,
		RunID:       runID,
		TaskID:      taskID,
		LogicalDate: logicalDate,
		XComReader:  xcomSt,
	}

	req := operator.ExecRequest{
		TIKey:     tiKey,
		Config:    config,
		XCom:      xcomSt,
		Logger:    logW,
		Templates: tmplCtx,
	}

	result, execErr := op.Execute(ctx, req)
	if execErr != nil {
		return string(state.StateFailed), execErr.Error()
	}
	return string(result.State), ""
}

// slogWriter adapts operator log output to slog.
type slogWriter struct {
	logger *slog.Logger
	buf    bytes.Buffer
}

func (w *slogWriter) Write(p []byte) (int, error) {
	w.buf.Write(p)
	for {
		idx := bytes.IndexByte(w.buf.Bytes(), '\n')
		if idx < 0 {
			break
		}
		line := string(w.buf.Bytes()[:idx])
		w.buf.Next(idx + 1)
		w.logger.Info(line)
	}
	return len(p), nil
}

// ── HTTP helpers ──────────────────────────────────────────────────────────────

func post(path string, body any) (*http.Response, error) {
	b, _ := json.Marshal(body)
	return http.Post(serverURL+"/api/v1"+path, "application/json", bytes.NewReader(b))
}

func register(workerID string, capacity int) error {
	h, _ := os.Hostname()
	resp, err := post("/workers/register", map[string]any{
		"worker_id": workerID,
		"capacity":  capacity,
		"hostname":  h,
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("register failed: %s: %s", resp.Status, body)
	}
	return nil
}

func deregister(workerID string) {
	req, err := http.NewRequest(http.MethodDelete, serverURL+"/api/v1/workers/"+workerID, nil)
	if err != nil {
		return
	}
	resp, err := http.DefaultClient.Do(req)
	if err == nil {
		resp.Body.Close()
	}
}

func drain(workerID string) {
	resp, err := post("/workers/"+workerID+"/drain", nil)
	if err == nil {
		resp.Body.Close()
	}
}

func heartbeat(workerID string, activeTasks int) error {
	resp, err := post("/workers/"+workerID+"/heartbeat", map[string]any{"active_tasks": activeTasks})
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

func claimTask(workerID string) (map[string]any, bool) {
	resp, err := post("/tasks/claim", map[string]any{"worker_id": workerID})
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return nil, false
	}
	var result map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, false
	}
	return result, true
}

func completeTask(workerID, key, taskState, errMsg string) error {
	resp, err := post("/tasks/"+key+"/complete", map[string]any{
		"worker_id": workerID,
		"state":     taskState,
		"error":     errMsg,
	})
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

func extractKey(task map[string]any) string {
	ti, ok := task["task_instance"].(map[string]any)
	if !ok {
		return ""
	}
	return fmt.Sprintf("%s/%s/%s/%d",
		stringField(ti, "DagID"),
		stringField(ti, "RunID"),
		stringField(ti, "TaskID"),
		int(floatField(ti, "TryNumber")),
	)
}

func stringField(m map[string]any, k string) string {
	v, _ := m[k].(string)
	return v
}

func floatField(m map[string]any, k string) float64 {
	v, _ := m[k].(float64)
	return v
}
