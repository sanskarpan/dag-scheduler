package operator

import (
	"fmt"
	"sync"

	"dag-scheduler/internal/dag"
)

// Registry maps OperatorType to its Operator implementation.
type Registry struct {
	mu  sync.RWMutex
	ops map[dag.OperatorType]Operator
}

func NewRegistry() *Registry {
	return &Registry{ops: make(map[dag.OperatorType]Operator)}
}

// Register adds an operator to the registry.
func (r *Registry) Register(op Operator) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ops[op.Type()] = op
}

// Get returns the operator for the given type.
func (r *Registry) Get(opType dag.OperatorType) (Operator, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	op, ok := r.ops[opType]
	if !ok {
		return nil, fmt.Errorf("operator %q not registered", opType)
	}
	return op, nil
}

// DefaultRegistry returns a Registry pre-populated with all built-in operators.
func DefaultRegistry() *Registry {
	r := NewRegistry()
	r.Register(&NoopOperator{})
	r.Register(&ShellOperator{})
	r.Register(NewHTTPOperator())
	r.Register(&BranchOperator{})
	r.Register(&PythonOperator{})
	r.Register(&SensorOperator{})
	return r
}
