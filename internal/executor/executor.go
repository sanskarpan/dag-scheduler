package executor

import (
	"context"
)

// Stats holds runtime metrics for an executor.
type Stats struct {
	ActiveWorkers int
	TotalCapacity int
	ActiveTasks   int
}

// Executor defines the interface for a task execution backend.
type Executor interface {
	Run(ctx context.Context) error
	Stats() Stats
}
