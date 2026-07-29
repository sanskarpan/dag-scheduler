package dag

import (
	"fmt"
	"time"

	"gopkg.in/yaml.v3"
)

func ParseYAML(data []byte) (*DAG, error) {
	var d DAG
	if err := yaml.Unmarshal(data, &d); err != nil {
		return nil, fmt.Errorf("yaml parse error: %w", err)
	}

	if d.DagID == "" {
		return nil, fmt.Errorf("dag_id is required")
	}
	if d.StartDate.IsZero() {
		return nil, fmt.Errorf("start_date is required")
	}
	if d.MaxActiveRuns == 0 {
		d.MaxActiveRuns = 1
	}
	if d.MaxActiveTasks == 0 {
		d.MaxActiveTasks = 16
	}

	applyDefaultArgs(&d)

	if err := d.BuildGraph(); err != nil {
		return nil, err
	}

	return &d, nil
}

func applyDefaultArgs(d *DAG) {
	def := d.DefaultArgs
	for i := range d.Tasks {
		t := &d.Tasks[i]
		if t.Retries == nil {
			t.Retries = def.Retries
		}
		if t.RetryDelay == nil {
			t.RetryDelay = def.RetryDelay
		}
		if t.RetryBackoff == nil {
			t.RetryBackoff = def.RetryBackoff
		}
		if t.RetryBackoffMax == nil {
			t.RetryBackoffMax = def.RetryBackoffMax
		}
		if t.ExecutionTimeout == nil {
			t.ExecutionTimeout = def.ExecutionTimeout
		}
		if t.Pool == "" && def.Pool != "" {
			t.Pool = def.Pool
		}
		if t.Pool == "" {
			t.Pool = "default"
		}
		if t.TriggerRule == "" {
			t.TriggerRule = TriggerAllSuccess
		}
	}
}

func (d *DAG) getRetries(t *TaskDef) int {
	if t.Retries != nil {
		return *t.Retries
	}
	return 0
}

func (d *DAG) getRetryDelay(t *TaskDef) time.Duration {
	if t.RetryDelay != nil {
		return *t.RetryDelay
	}
	return 30 * time.Second
}

func (d *DAG) getRetryBackoff(t *TaskDef) bool {
	if t.RetryBackoff != nil {
		return *t.RetryBackoff
	}
	return false
}

func (d *DAG) getRetryBackoffMax(t *TaskDef) time.Duration {
	if t.RetryBackoffMax != nil {
		return *t.RetryBackoffMax
	}
	return 10 * time.Minute
}
