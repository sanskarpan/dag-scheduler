package unit_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"dag-scheduler/internal/dag"
)

// TestRegistry_HotReload verifies that the fsnotify-based Watch() mechanism
// detects a new YAML file written to the DAG directory and loads it into the
// registry within a short polling window.
func TestRegistry_HotReload(t *testing.T) {
	dir := t.TempDir()

	initial := `dag_id: initial-dag
start_date: "2024-01-01T00:00:00Z"
schedule: "@manual"
tasks:
  - task_id: t1
    operator: noop
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "initial.yaml"), []byte(initial), 0644))

	registry := dag.NewRegistry()
	require.NoError(t, registry.Load(dir))

	_, ok := registry.Get("initial-dag")
	require.True(t, ok, "initial-dag should be loaded")

	// Notify channel: closed when "hot-reload-dag" is loaded.
	loaded := make(chan struct{})
	go func() {
		_ = registry.Watch(dir, func(dagID string, err error) {
			if err == nil && dagID == "hot-reload-dag" {
				select {
				case <-loaded:
				default:
					close(loaded)
				}
			}
		})
	}()

	time.Sleep(100 * time.Millisecond)

	second := `dag_id: hot-reload-dag
start_date: "2024-01-01T00:00:00Z"
schedule: "@manual"
tasks:
  - task_id: t1
    operator: noop
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "hot.yaml"), []byte(second), 0644))

	select {
	case <-loaded:
		// success
	case <-time.After(3 * time.Second):
		assert.Fail(t, "hot-reload-dag was not loaded within 3 seconds")
	}
}

// TestRegistry_HotReload_FileUpdate verifies that modifying an existing DAG
// YAML file triggers a reload and the registry reflects the updated DAG.
func TestRegistry_HotReload_FileUpdate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "dag.yaml")

	v1 := `dag_id: mutable-dag
start_date: "2024-01-01T00:00:00Z"
schedule: "@manual"
description: "version 1"
tasks:
  - task_id: t1
    operator: noop
`
	require.NoError(t, os.WriteFile(path, []byte(v1), 0644))

	registry := dag.NewRegistry()
	require.NoError(t, registry.Load(dir))

	d, ok := registry.Get("mutable-dag")
	require.True(t, ok)
	assert.Equal(t, "version 1", d.Description)

	updated := make(chan struct{})
	go func() {
		_ = registry.Watch(dir, func(dagID string, err error) {
			if err == nil && dagID == "mutable-dag" {
				select {
				case <-updated:
				default:
					close(updated)
				}
			}
		})
	}()

	time.Sleep(100 * time.Millisecond)

	v2 := `dag_id: mutable-dag
start_date: "2024-01-01T00:00:00Z"
schedule: "@manual"
description: "version 2"
tasks:
  - task_id: t1
    operator: noop
  - task_id: t2
    operator: noop
    depends_on: [t1]
`
	require.NoError(t, os.WriteFile(path, []byte(v2), 0644))

	select {
	case <-updated:
	case <-time.After(3 * time.Second):
		assert.Fail(t, "DAG was not updated to version 2 within 3 seconds")
		return
	}

	d2, ok := registry.Get("mutable-dag")
	require.True(t, ok)
	assert.Equal(t, "version 2", d2.Description)
}

// TestRegistry_HotReload_InvalidYAML verifies that a parse error in a new file
// does not crash the watcher or clear the existing registry.
func TestRegistry_HotReload_InvalidYAML(t *testing.T) {
	dir := t.TempDir()

	good := `dag_id: good-dag
start_date: "2024-01-01T00:00:00Z"
schedule: "@manual"
tasks:
  - task_id: t1
    operator: noop
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "good.yaml"), []byte(good), 0644))

	registry := dag.NewRegistry()
	require.NoError(t, registry.Load(dir))

	errReceived := make(chan struct{})
	go func() {
		_ = registry.Watch(dir, func(dagID string, err error) {
			if err != nil {
				select {
				case <-errReceived:
				default:
					close(errReceived)
				}
			}
		})
	}()

	time.Sleep(100 * time.Millisecond)

	require.NoError(t, os.WriteFile(filepath.Join(dir, "bad.yaml"),
		[]byte("dag_id: [unclosed bracket"), 0644))

	select {
	case <-errReceived:
	case <-time.After(3 * time.Second):
		// If no error callback fired, the watcher may have silently skipped it —
		// either way the good DAG must still be present.
	}

	_, ok := registry.Get("good-dag")
	assert.True(t, ok, "good-dag must still be present after a parse error")
}

// TestRegistry_Reload verifies the synchronous Reload() method.
func TestRegistry_Reload(t *testing.T) {
	dir := t.TempDir()

	v1 := `dag_id: reload-dag
start_date: "2024-01-01T00:00:00Z"
schedule: "@manual"
tasks:
  - task_id: t1
    operator: noop
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "dag.yaml"), []byte(v1), 0644))

	registry := dag.NewRegistry()
	require.NoError(t, registry.Load(dir))

	_, ok := registry.Get("reload-dag")
	require.True(t, ok)

	v2 := `dag_id: reload-dag
start_date: "2024-01-01T00:00:00Z"
schedule: "@manual"
description: "reloaded"
tasks:
  - task_id: t1
    operator: noop
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "dag.yaml"), []byte(v2), 0644))
	require.NoError(t, registry.Reload(dir))

	d, ok := registry.Get("reload-dag")
	require.True(t, ok)
	assert.Equal(t, "reloaded", d.Description)
}
