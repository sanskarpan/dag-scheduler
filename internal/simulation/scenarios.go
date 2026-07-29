package simulation

import (
	"context"
	"fmt"
	"time"

	"dag-scheduler/internal/dag"
	"dag-scheduler/internal/scheduler"
	"dag-scheduler/internal/store"
)

// ScenarioRunner wraps the scheduler and registry to trigger named demo scenarios.
type ScenarioRunner struct {
	registry *dag.Registry
	sched    *scheduler.Scheduler
	st       store.MetadataStore
}

// NewScenarioRunner creates a ScenarioRunner backed by the given components.
func NewScenarioRunner(registry *dag.Registry, sched *scheduler.Scheduler, st store.MetadataStore) *ScenarioRunner {
	return &ScenarioRunner{registry: registry, sched: sched, st: st}
}

// Scenarios is the canonical list of available demo scenario names.
var Scenarios = []string{
	"simple_linear",
	"fan_out_fan_in",
	"retry_storm",
	"upstream_failure",
	"branch_skip",
	"trigger_rules",
	"worker_crash",
	"pool_contention",
	"sensor_wait",
	"backfill",
	"cycle_detection",
	"dead_letter",
}

// Run triggers the named scenario DAG. The DAG must already be loaded in the
// registry (i.e. the corresponding dags/examples/<name>.yaml must have been
// parsed at startup or via reload).
func (sr *ScenarioRunner) Run(ctx context.Context, name string) (*store.DagRun, error) {
	_, ok := sr.registry.Get(name)
	if !ok {
		return nil, fmt.Errorf("scenario DAG %q not found — load dags/examples/%s.yaml first", name, name)
	}
	return sr.sched.TriggerRun(ctx, name, map[string]any{
		"scenario":   name,
		"started_at": time.Now().Format(time.RFC3339),
	})
}
