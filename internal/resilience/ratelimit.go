package resilience

import (
	"math"
	"sync"
	"time"
)

// TokenBucket is a thread-safe token bucket rate limiter.
// A nil *TokenBucket allows every call (rate limiting disabled).
type TokenBucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
	now    func() time.Time
}

// NewTokenBucket returns a limiter allowing rps requests per second with a
// burst of rps. If rps <= 0, rate limiting is disabled and nil is returned.
func NewTokenBucket(rps int) *TokenBucket {
	if rps <= 0 {
		return nil
	}
	now := time.Now
	return &TokenBucket{
		rate:   float64(rps),
		burst:  float64(rps),
		tokens: float64(rps),
		last:   now(),
		now:    now,
	}
}

// Allow reports whether one request may proceed now.
func (b *TokenBucket) Allow() bool {
	if b == nil {
		return true
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.now()
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = math.Min(b.burst, b.tokens+elapsed*b.rate)
		b.last = now
	}

	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}
