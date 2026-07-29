package operator

import (
	"context"
	"fmt"
	"strings"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/template"
)

type BranchOperator struct{}

func (b *BranchOperator) Type() dag.OperatorType { return dag.OpBranch }

func (b *BranchOperator) Execute(ctx context.Context, req ExecRequest) (ExecResult, error) {
	// Evaluate condition
	condition, _ := req.Config["condition"].(string)
	ifTrue, _ := req.Config["if_true"].(string)
	ifFalse, _ := req.Config["if_false"].(string)

	if condition == "" {
		return ExecResult{State: state.StateFailed}, fmt.Errorf("branch operator: missing condition")
	}

	rendered, err := template.Render(ctx, condition, req.Templates)
	if err != nil {
		return ExecResult{State: state.StateFailed}, err
	}

	rendered = strings.TrimSpace(rendered)
	// Evaluate as truthy (non-empty, non-"false", non-"0")
	var branch string
	if rendered != "" && rendered != "false" && rendered != "0" {
		branch = ifTrue
	} else {
		branch = ifFalse
	}

	if branch == "" {
		return ExecResult{State: state.StateFailed}, fmt.Errorf("branch operator: no branch selected")
	}

	return ExecResult{
		State:      state.StateSuccess,
		BranchTake: branch,
	}, nil
}
