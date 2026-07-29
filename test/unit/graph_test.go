package unit

import (
	"testing"
	"time"

	"dag-scheduler/internal/dag"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGraph_TopoSortDeterministic(t *testing.T) {
	yamlSrc := `
dag_id: t
start_date: "2026-01-01T00:00:00Z"
tasks:
  - {task_id: d, depends_on: [b, c]}
  - {task_id: b, depends_on: [a]}
  - {task_id: c, depends_on: [a]}
  - {task_id: a}
`
	d1, err := dag.ParseYAML([]byte(yamlSrc))
	require.NoError(t, err)
	d2, err := dag.ParseYAML([]byte(yamlSrc))
	require.NoError(t, err)
	assert.Equal(t, d1.TopoOrder(), d2.TopoOrder(), "topo order must be deterministic")
	assert.Equal(t, []string{"a", "b", "c", "d"}, d1.TopoOrder())
}

func TestGraph_CycleDetected(t *testing.T) {
	yamlSrc := `
dag_id: t
start_date: "2026-01-01T00:00:00Z"
tasks:
  - {task_id: a, depends_on: [c]}
  - {task_id: b, depends_on: [a]}
  - {task_id: c, depends_on: [b]}
`
	_, err := dag.ParseYAML([]byte(yamlSrc))
	require.ErrorIs(t, err, dag.ErrCycleDetected)
	assert.Contains(t, err.Error(), "a")
	assert.Contains(t, err.Error(), "b")
	assert.Contains(t, err.Error(), "c")
}

func TestGraph_SelfLoop(t *testing.T) {
	yamlSrc := `
dag_id: t
start_date: "2026-01-01T00:00:00Z"
tasks:
  - {task_id: a, depends_on: [a]}
`
	_, err := dag.ParseYAML([]byte(yamlSrc))
	require.ErrorIs(t, err, dag.ErrCycleDetected)
}

func TestGraph_UnknownDependency(t *testing.T) {
	yamlSrc := `
dag_id: t
start_date: "2026-01-01T00:00:00Z"
tasks:
  - {task_id: a, depends_on: [nonexistent]}
`
	_, err := dag.ParseYAML([]byte(yamlSrc))
	require.Error(t, err)
}

func TestSchedule_CronNext(t *testing.T) {
	yamlSrc := `
dag_id: t
start_date: "2026-01-01T00:00:00Z"
schedule: "0 2 * * *"
tasks:
  - {task_id: a}
`
	d, err := dag.ParseYAML([]byte(yamlSrc))
	require.NoError(t, err)

	from := time.Date(2026, 1, 1, 3, 0, 0, 0, time.UTC)
	next := d.NextSchedule(from)
	expected := time.Date(2026, 1, 2, 2, 0, 0, 0, time.UTC)
	assert.Equal(t, expected, next)
}
