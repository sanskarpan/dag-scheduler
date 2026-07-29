package template

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"text/template"
	"time"

	"dag-scheduler/internal/store"
	"dag-scheduler/internal/xcom"
)

type TemplateContext struct {
	DagID       string
	RunID       string
	TaskID      string
	TryNumber   int
	LogicalDate time.Time
	XComReader  xcom.XComReader
}

func (tc TemplateContext) DS() string {
	return tc.LogicalDate.Format("2006-01-02")
}

func (tc TemplateContext) DsNodash() string {
	return tc.LogicalDate.Format("20060102")
}

func (tc TemplateContext) TS() string {
	return tc.LogicalDate.Format(time.RFC3339)
}

func Render(ctx context.Context, tmplStr string, tc TemplateContext) (string, error) {
	funcMap := template.FuncMap{
		"ds":         func() string { return tc.DS() },
		"ds_nodash":  func() string { return tc.DsNodash() },
		"run_id":     func() string { return tc.RunID },
		"dag_id":     func() string { return tc.DagID },
		"task_id":    func() string { return tc.TaskID },
		"ts":         func() string { return tc.TS() },
		"try_number": func() int { return tc.TryNumber },
		"xcom": func(taskID, key string) string {
			if tc.XComReader == nil {
				return ""
			}
			val, err := tc.XComReader.Pull(ctx, tc.DagID, tc.RunID, taskID, key)
			if err != nil {
				return ""
			}
			// Try to unmarshal as string first
			var s string
			if err := json.Unmarshal(val, &s); err == nil {
				return s
			}
			return string(val)
		},
	}

	t, err := template.New("").Funcs(funcMap).Parse(tmplStr)
	if err != nil {
		return "", fmt.Errorf("template parse error: %w", err)
	}

	var buf bytes.Buffer
	if err := t.Execute(&buf, nil); err != nil {
		return "", fmt.Errorf("template execute error: %w", err)
	}
	return buf.String(), nil
}

// RenderConfig renders all string values in a config map.
func RenderConfig(ctx context.Context, config map[string]any, tc TemplateContext) (map[string]any, error) {
	out := make(map[string]any, len(config))
	for k, v := range config {
		switch val := v.(type) {
		case string:
			rendered, err := Render(ctx, val, tc)
			if err != nil {
				return nil, fmt.Errorf("rendering config key %q: %w", k, err)
			}
			out[k] = rendered
		default:
			out[k] = v
		}
	}
	return out, nil
}

// TaskInstanceTemplateContext builds a TemplateContext from a TaskInstance.
func TaskInstanceTemplateContext(ti *store.TaskInstance, reader xcom.XComReader) TemplateContext {
	return TemplateContext{
		DagID:       ti.DagID,
		RunID:       ti.RunID,
		TaskID:      ti.TaskID,
		TryNumber:   ti.TryNumber,
		LogicalDate: ti.LogicalDate,
		XComReader:  reader,
	}
}
