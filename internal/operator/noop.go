package operator

import (
	"context"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
)

type NoopOperator struct{}

func (n *NoopOperator) Type() dag.OperatorType { return dag.OpNoop }

func (n *NoopOperator) Execute(_ context.Context, _ ExecRequest) (ExecResult, error) {
	return ExecResult{State: state.StateSuccess}, nil
}
