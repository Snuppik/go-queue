package resilience

import (
	"errors"
	"testing"
	"time"
)

func TestBackoffBounds(t *testing.T) {
	cases := []struct {
		attempt int
		min     time.Duration
		max     time.Duration
	}{
		{0, BaseDelay / 2, BaseDelay},
		{1, BaseDelay / 2, BaseDelay},
		{2, BaseDelay, 2 * BaseDelay},
		{3, 2 * BaseDelay, 4 * BaseDelay},
		{100, MaxDelay / 2, MaxDelay},
	}

	for _, tc := range cases {
		for i := 0; i < 100; i++ {
			got := Backoff(tc.attempt)
			if got < tc.min || got > tc.max {
				t.Fatalf("Backoff(%d) = %v, want in [%v, %v]", tc.attempt, got, tc.min, tc.max)
			}
		}
	}
}

func TestBreakerOpensAfterThreshold(t *testing.T) {
	b := NewBreaker(3, time.Second)

	for i := 0; i < 3; i++ {
		if err := b.Allow(); err != nil {
			t.Fatalf("Allow before threshold: %v", err)
		}
		b.RecordFailure()
	}

	if b.State() != StateOpen {
		t.Fatalf("state = %v, want open", b.State())
	}
	if err := b.Allow(); !errors.Is(err, ErrOpen) {
		t.Fatalf("Allow while open: err = %v, want ErrOpen", err)
	}
}

func TestBreakerHalfOpenAndClose(t *testing.T) {
	now := time.Unix(1000, 0)
	b := NewBreaker(2, time.Second)
	b.now = func() time.Time { return now }

	b.RecordFailure()
	b.RecordFailure()
	if b.State() != StateOpen {
		t.Fatalf("state = %v, want open", b.State())
	}

	// Cooldown not elapsed: still rejected.
	now = now.Add(500 * time.Millisecond)
	if err := b.Allow(); !errors.Is(err, ErrOpen) {
		t.Fatalf("Allow before cooldown: err = %v, want ErrOpen", err)
	}

	// Cooldown elapsed: single probe is allowed.
	now = now.Add(time.Second)
	if err := b.Allow(); err != nil {
		t.Fatalf("Allow after cooldown: %v", err)
	}
	// A second concurrent probe must be rejected.
	if err := b.Allow(); !errors.Is(err, ErrOpen) {
		t.Fatalf("second probe: err = %v, want ErrOpen", err)
	}

	// Successful probe closes the breaker.
	b.RecordSuccess()
	if b.State() != StateClosed {
		t.Fatalf("state = %v, want closed", b.State())
	}
	if err := b.Allow(); err != nil {
		t.Fatalf("Allow after close: %v", err)
	}
}

func TestBreakerHalfOpenFailureReopens(t *testing.T) {
	now := time.Unix(1000, 0)
	b := NewBreaker(1, time.Second)
	b.now = func() time.Time { return now }

	b.RecordFailure()
	if b.State() != StateOpen {
		t.Fatalf("state = %v, want open", b.State())
	}

	now = now.Add(2 * time.Second)
	if err := b.Allow(); err != nil {
		t.Fatalf("probe: %v", err)
	}
	b.RecordFailure()

	if b.State() != StateOpen {
		t.Fatalf("state after failed probe = %v, want open", b.State())
	}
	if err := b.Allow(); !errors.Is(err, ErrOpen) {
		t.Fatalf("Allow right after reopen: err = %v, want ErrOpen", err)
	}
}

func TestBreakerSuccessResetsFailureCount(t *testing.T) {
	b := NewBreaker(2, time.Second)

	b.RecordFailure()
	b.RecordSuccess()
	b.RecordFailure()

	if b.State() != StateClosed {
		t.Fatalf("state = %v, want closed", b.State())
	}
}

func TestTokenBucket(t *testing.T) {
	now := time.Unix(1000, 0)
	b := NewTokenBucket(2)
	if b == nil {
		t.Fatal("expected non-nil bucket")
	}
	b.now = func() time.Time { return now }
	b.last = now

	// Burst of 2 is available immediately.
	if !b.Allow() || !b.Allow() {
		t.Fatal("expected initial burst to be allowed")
	}
	if b.Allow() {
		t.Fatal("expected bucket to be empty")
	}

	// After half a second, one token is replenished (rate 2/s).
	now = now.Add(500 * time.Millisecond)
	if !b.Allow() {
		t.Fatal("expected one token after 500ms")
	}
	if b.Allow() {
		t.Fatal("expected empty bucket again")
	}
}

func TestTokenBucketDisabled(t *testing.T) {
	var b *TokenBucket = NewTokenBucket(0)
	if b != nil {
		t.Fatal("expected nil bucket for rps <= 0")
	}
	for i := 0; i < 10; i++ {
		if !b.Allow() {
			t.Fatal("nil bucket must allow everything")
		}
	}
}
