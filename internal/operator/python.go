package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"sync"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
)

type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (lw *lockedWriter) Write(p []byte) (int, error) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	return lw.w.Write(p)
}

type PythonOperator struct{}

func (p *PythonOperator) Type() dag.OperatorType { return dag.OpPython }

func (p *PythonOperator) Execute(ctx context.Context, req ExecRequest) (ExecResult, error) {
	var args []string
	if script, ok := req.Config["script"].(string); ok {
		args = []string{script}
	} else if code, ok := req.Config["code"].(string); ok {
		args = []string{"-c", code}
	} else {
		return ExecResult{State: state.StateFailed}, fmt.Errorf("python operator: must specify 'script' or 'code'")
	}

	var stdout bytes.Buffer
	cmd := exec.CommandContext(ctx, "python3", args...)
	if req.Logger != nil {
		safeLogger := &lockedWriter{w: req.Logger}
		cmd.Stdout = io.MultiWriter(&stdout, safeLogger)
		cmd.Stderr = safeLogger
	} else {
		cmd.Stdout = &stdout
	}

	if err := cmd.Run(); err != nil {
		return ExecResult{State: state.StateFailed}, err
	}

	// Parse JSON stdout into XCom
	var xcoms map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &xcoms); err == nil {
		return ExecResult{State: state.StateSuccess, XComPush: xcoms}, nil
	}
	return ExecResult{State: state.StateSuccess}, nil
}
