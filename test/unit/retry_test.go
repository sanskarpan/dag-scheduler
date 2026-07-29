package unit

import (
	"testing"
	"time"

	"dag-scheduler/internal/scheduler"

	"github.com/stretchr/testify/assert"
)

func TestRetry_JitterBounds(t *testing.T) {
	base := 30 * time.Second
	for i := 0; i < 1000; i++ {
		d := scheduler.NextRetryDelay(base, 3, true, 10*time.Minute)
		exp := float64(base) * 4 // 2^(3-1)
		assert.GreaterOrEqual(t, float64(d), exp*0.1)
		assert.Less(t, float64(d), exp)
	}
}

func TestRetry_CappedAtMax(t *testing.T) {
	d := scheduler.NextRetryDelay(30*time.Second, 20, true, 10*time.Minute)
	assert.LessOrEqual(t, d, 10*time.Minute)
}

func TestRetry_NoBackoffIsConstant(t *testing.T) {
	base := 30 * time.Second
	for i := 1; i <= 5; i++ {
		d := scheduler.NextRetryDelay(base, i, false, 0)
		assert.Equal(t, base, d)
	}
}

func TestRetry_ExponentialGrowth(t *testing.T) {
	base := 10 * time.Second
	// With full jitter, values are random but the max possible value grows exponentially
	// Just check that attempt 5 can produce larger values than attempt 1
	// Run many samples and check the max seen increases
	var maxAttempt1, maxAttempt5 time.Duration
	for i := 0; i < 1000; i++ {
		d1 := scheduler.NextRetryDelay(base, 1, true, time.Hour)
		d5 := scheduler.NextRetryDelay(base, 5, true, time.Hour)
		if d1 > maxAttempt1 {
			maxAttempt1 = d1
		}
		if d5 > maxAttempt5 {
			maxAttempt5 = d5
		}
	}
	assert.Greater(t, maxAttempt5, maxAttempt1, "higher attempts should produce larger max delays")
}
