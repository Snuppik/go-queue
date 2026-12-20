package resilience

import (
	"math/rand/v2"
	"time"
)

const (
	// BaseDelay is the delay before the first retry.
	BaseDelay = 500 * time.Millisecond
	// MaxDelay caps the exponential backoff.
	MaxDelay = 30 * time.Second
)

// Backoff returns an exponentially growing delay with full jitter for the given
// 1-based attempt number. The result is uniformly distributed in [d/2, d],
// where d = min(MaxDelay, BaseDelay*2^(attempt-1)).
func Backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}

	d := BaseDelay
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= MaxDelay {
			d = MaxDelay
			break
		}
	}

	half := d / 2
	if half <= 0 {
		return d
	}
	return half + time.Duration(rand.Int64N(int64(d-half)+1))
}
