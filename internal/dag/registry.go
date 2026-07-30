package dag

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/fsnotify/fsnotify"
)

type Registry struct {
	mu     sync.RWMutex
	dags   map[string]*DAG
	paused map[string]bool // Bug 16: separate paused state protected by mu
}

func NewRegistry() *Registry {
	return &Registry{dags: make(map[string]*DAG), paused: make(map[string]bool)}
}

func (r *Registry) Register(d *DAG) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dags[d.DagID] = d
	r.paused[d.DagID] = d.Paused
}

// SetPaused atomically updates the paused state for a DAG.
// Returns false if the DAG is not registered.
func (r *Registry) SetPaused(dagID string, paused bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.dags[dagID]; !ok {
		return false
	}
	r.paused[dagID] = paused
	return true
}

// IsPaused returns the current paused state for a DAG, safe for concurrent use.
func (r *Registry) IsPaused(dagID string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.paused[dagID]
}

func (r *Registry) Get(dagID string) (*DAG, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.dags[dagID]
	return d, ok
}

func (r *Registry) All() []*DAG {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*DAG, 0, len(r.dags))
	for _, d := range r.dags {
		out = append(out, d)
	}
	return out
}

func (r *Registry) Load(dir string) error {
	return filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil // skip unreadable entries
		}
		if d.IsDir() || filepath.Ext(path) != ".yaml" {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("reading %s: %w", path, err)
		}
		dag, err := ParseYAML(data)
		if err != nil {
			// Log but don't abort — a bad YAML shouldn't stop loading others
			return nil
		}
		r.mu.Lock()
		r.dags[dag.DagID] = dag
		if !r.paused[dag.DagID] {
			r.paused[dag.DagID] = dag.Paused
		}
		r.mu.Unlock()
		return nil
	})
}

func (r *Registry) Reload(dir string) error {
	return r.Load(dir)
}

func (r *Registry) Watch(dir string, onReload func(dagID string, err error)) error {
	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return err
	}
	// Watch the root dir and all subdirectories
	addErr := filepath.WalkDir(dir, func(path string, d os.DirEntry, _ error) error {
		if d != nil && d.IsDir() {
			_ = watcher.Add(path)
		}
		return nil
	})
	if addErr != nil {
		watcher.Close()
		return addErr
	}
	go func() {
		defer watcher.Close()
		for {
			select {
			case event, ok := <-watcher.Events:
				if !ok {
					return
				}
				if event.Has(fsnotify.Write) || event.Has(fsnotify.Create) {
					if filepath.Ext(event.Name) == ".yaml" {
						data, err := os.ReadFile(event.Name)
						if err != nil {
							onReload("", err)
							continue
						}
						d, err := ParseYAML(data)
						if err != nil {
							onReload("", err)
							continue
						}
						r.mu.Lock()
						r.dags[d.DagID] = d
						if !r.paused[d.DagID] {
							r.paused[d.DagID] = d.Paused
						}
						r.mu.Unlock()
						onReload(d.DagID, nil)
					}
				}
			case err, ok := <-watcher.Errors:
				if !ok {
					return
				}
				onReload("", err)
			}
		}
	}()
	return nil
}
