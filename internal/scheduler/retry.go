package scheduler

import (
	"math"
	"math/rand"
	"time"
)

// NextRetryDelay implements exponential backoff with full jitter.
// attempt is 1-indexed: attempt=1 is the first retry.
func NextRetryDelay(base time.Duration, attempt int, backoff bool, max time.Duration) time.Duration {
	if !backoff {
		return base
	}
	if attempt < 1 {
		attempt = 1
	}

	exp := float64(base) * math.Pow(2, float64(attempt-1))
	if max > 0 && time.Duration(exp) > max {
		exp = float64(max)
	}

	jittered := rand.Float64() * exp

	if floor := exp * 0.1; jittered < floor {
		jittered = floor
	}

	return time.Duration(jittered)
}
