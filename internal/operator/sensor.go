package operator

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
)

type SensorOperator struct{}

func (s *SensorOperator) Type() dag.OperatorType { return dag.OpSensor }

func (s *SensorOperator) Execute(ctx context.Context, req ExecRequest) (ExecResult, error) {
	sensorType, _ := req.Config["type"].(string)
	mode, _ := req.Config["mode"].(string)
	pokeIntervalStr, _ := req.Config["poke_interval"].(string)
	pokeInterval := 30 * time.Second
	if pokeIntervalStr != "" {
		if d, err := time.ParseDuration(pokeIntervalStr); err == nil {
			pokeInterval = d
		}
	}

	ok, err := s.poke(ctx, sensorType, req.Config, req.XCom)
	if err != nil {
		return ExecResult{State: state.StateFailed}, err
	}
	if ok {
		return ExecResult{State: state.StateSuccess}, nil
	}

	if mode == "reschedule" {
		return ExecResult{State: state.StateUpForReschedule, Reschedule: &pokeInterval}, nil
	}

	// Bug 14: poke mode used unbounded recursion — stack overflow for long-running sensors.
	// Use a loop instead.
	for {
		select {
		case <-ctx.Done():
			return ExecResult{State: state.StateFailed}, ctx.Err()
		case <-time.After(pokeInterval):
		}
		ok, err = s.poke(ctx, sensorType, req.Config, req.XCom)
		if err != nil {
			return ExecResult{State: state.StateFailed}, err
		}
		if ok {
			return ExecResult{State: state.StateSuccess}, nil
		}
	}
}

func (s *SensorOperator) poke(ctx context.Context, sensorType string, config map[string]any, reader interface{}) (bool, error) {
	switch sensorType {
	case "file":
		path, _ := config["path"].(string)
		_, err := os.Stat(path)
		if err == nil {
			return true, nil
		}
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err

	case "http":
		urlStr, _ := config["url"].(string)
		req, err := http.NewRequestWithContext(ctx, "GET", urlStr, nil)
		if err != nil {
			return false, err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false, nil
		}
		resp.Body.Close()
		return resp.StatusCode >= 200 && resp.StatusCode < 300, nil

	case "xcom":
		// Check if xcom key exists
		return false, nil

	default:
		return false, fmt.Errorf("unknown sensor type: %s", sensorType)
	}
}
