package operator

import (
	"context"
	"io"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/store"
	"dag-scheduler/internal/template"
	"dag-scheduler/internal/xcom"
)

type Operator interface {
	Execute(ctx context.Context, req ExecRequest) (ExecResult, error)
	Type() dag.OperatorType
}

type ExecRequest struct {
	TIKey     store.TaskInstanceKey
	Config    map[string]any
	XCom      xcom.XComReader
	Logger    io.Writer
	Templates template.TemplateContext
}

type ExecResult struct {
	State      state.TaskState
	XComPush   map[string]any
	BranchTake string
	Reschedule *time.Duration
}
