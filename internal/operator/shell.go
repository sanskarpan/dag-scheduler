package operator

import (
	"context"
	"fmt"
	"os/exec"
	"syscall"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
	"dag-scheduler/internal/template"
)

type ShellOperator struct{}

func (s *ShellOperator) Type() dag.OperatorType { return dag.OpShell }

func (s *ShellOperator) Execute(ctx context.Context, req ExecRequest) (ExecResult, error) {
	cmdStr, _ := req.Config["command"].(string)
	if cmdStr == "" {
		return ExecResult{State: state.StateFailed}, fmt.Errorf("shell operator: missing command")
	}

	// Render templates in the command
	rendered, err := template.Render(ctx, cmdStr, req.Templates)
	if err != nil {
		return ExecResult{State: state.StateFailed}, err
	}

	cmd := exec.CommandContext(ctx, "sh", "-c", rendered)
	// Kill the entire process group on context cancellation
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if req.Logger != nil {
		cmd.Stdout = req.Logger
		cmd.Stderr = req.Logger
	}

	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return ExecResult{State: state.StateFailed}, fmt.Errorf("command killed (timeout/cancel): %w", ctx.Err())
		}
		return ExecResult{State: state.StateFailed}, fmt.Errorf("command failed: %w", err)
	}
	return ExecResult{State: state.StateSuccess}, nil
}
