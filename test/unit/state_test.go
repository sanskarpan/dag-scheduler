package unit

import (
	"testing"

	"dag-scheduler/internal/state"

	"github.com/stretchr/testify/assert"
)

func TestState_TerminalHasNoTransitions(t *testing.T) {
	terminals := []state.TaskState{
		state.StateSuccess,
		state.StateFailed,
		state.StateUpstreamFailed,
		state.StateSkipped,
	}
	for _, s := range terminals {
		assert.False(t, state.CanTransition(s, state.StateScheduled), "%s should have no transitions", s)
		assert.False(t, state.CanTransition(s, state.StateRunning), "%s should have no transitions", s)
	}
}

func TestState_ValidTransitionsOnly(t *testing.T) {
	allStates := []state.TaskState{
		state.StateNone, state.StateScheduled, state.StateQueued, state.StateRunning,
		state.StateSuccess, state.StateFailed, state.StateUpstreamFailed, state.StateSkipped,
		state.StateUpForRetry, state.StateUpForReschedule, state.StateDeferred,
	}
	// none -> scheduled is valid
	assert.True(t, state.CanTransition(state.StateNone, state.StateScheduled))
	// none -> running is NOT valid
	assert.False(t, state.CanTransition(state.StateNone, state.StateRunning))
	// running -> success is valid
	assert.True(t, state.CanTransition(state.StateRunning, state.StateSuccess))
	// success -> anything is invalid
	for _, to := range allStates {
		assert.False(t, state.CanTransition(state.StateSuccess, to))
	}
}

func TestState_RunningToTerminal(t *testing.T) {
	assert.True(t, state.CanTransition(state.StateRunning, state.StateSuccess))
	assert.True(t, state.CanTransition(state.StateRunning, state.StateFailed))
	assert.True(t, state.CanTransition(state.StateRunning, state.StateUpForRetry))
	assert.True(t, state.CanTransition(state.StateRunning, state.StateUpForReschedule))
	assert.True(t, state.CanTransition(state.StateRunning, state.StateDeferred))
}

func TestState_NoResurrection(t *testing.T) {
	terminals := []state.TaskState{
		state.StateSuccess, state.StateFailed, state.StateUpstreamFailed, state.StateSkipped,
	}
	nonTerminals := []state.TaskState{
		state.StateNone, state.StateScheduled, state.StateQueued, state.StateRunning,
		state.StateUpForRetry,
	}
	for _, from := range terminals {
		for _, to := range nonTerminals {
			assert.False(t, state.CanTransition(from, to),
				"terminal %s should not transition to %s", from, to)
		}
	}
}
