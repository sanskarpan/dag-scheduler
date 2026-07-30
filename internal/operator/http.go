package operator

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/state"
)

type HTTPOperator struct {
	client *http.Client
}

func NewHTTPOperator() *HTTPOperator {
	// Bug 50: no timeout means a stalled server holds the goroutine forever.
	// The execution context also cancels the request, but this is the safety net.
	return &HTTPOperator{client: &http.Client{Timeout: 5 * time.Minute}}
}

func (h *HTTPOperator) Type() dag.OperatorType { return dag.OpHTTP }

func (h *HTTPOperator) Execute(ctx context.Context, req ExecRequest) (ExecResult, error) {
	urlStr, _ := req.Config["url"].(string)
	method, _ := req.Config["method"].(string)
	if method == "" {
		method = "GET"
	}
	method = strings.ToUpper(method)

	var body io.Reader
	if bodyVal, ok := req.Config["body"]; ok {
		switch b := bodyVal.(type) {
		case string:
			body = strings.NewReader(b)
		default:
			encoded, _ := json.Marshal(b)
			body = bytes.NewReader(encoded)
		}
	}

	httpReq, err := http.NewRequestWithContext(ctx, method, urlStr, body)
	if err != nil {
		return ExecResult{State: state.StateFailed}, err
	}

	if headers, ok := req.Config["headers"].(map[string]any); ok {
		for k, v := range headers {
			httpReq.Header.Set(k, fmt.Sprintf("%v", v))
		}
	}

	resp, err := h.client.Do(httpReq)
	if err != nil {
		return ExecResult{State: state.StateFailed}, err
	}
	defer resp.Body.Close()

	respBody, _ := io.ReadAll(resp.Body)
	if req.Logger != nil {
		fmt.Fprintf(req.Logger, "HTTP %d: %s\n", resp.StatusCode, string(respBody))
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return ExecResult{State: state.StateFailed},
			fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(respBody))
	}

	return ExecResult{
		State:    state.StateSuccess,
		XComPush: map[string]any{"response": string(respBody)},
	}, nil
}
