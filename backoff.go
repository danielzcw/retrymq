package retrymq

import (
	"math"
	"math/rand"
	"time"
)

// BackoffStrategy computes the delay before the n-th retry attempt (0-indexed).
type BackoffStrategy interface {
	Delay(attempt int) time.Duration
}

// ExponentialBackoff returns a backoff that grows as initial * multiplier^attempt,
// capped at maxInterval, with optional jitter.
func ExponentialBackoff(initial time.Duration, multiplier float64, maxInterval time.Duration) BackoffStrategy {
	return &exponentialBackoff{
		initial:     initial,
		multiplier:  multiplier,
		maxInterval: maxInterval,
	}
}

type exponentialBackoff struct {
	initial     time.Duration
	multiplier  float64
	maxInterval time.Duration
}

func (b *exponentialBackoff) Delay(attempt int) time.Duration {
	delay := float64(b.initial) * math.Pow(b.multiplier, float64(attempt))
	if time.Duration(delay) > b.maxInterval {
		return b.maxInterval
	}
	return time.Duration(delay)
}

// LinearBackoff returns a backoff that grows as interval * (attempt+1).
func LinearBackoff(interval time.Duration) BackoffStrategy {
	return &linearBackoff{interval: interval}
}

type linearBackoff struct {
	interval time.Duration
}

func (b *linearBackoff) Delay(attempt int) time.Duration {
	return b.interval * time.Duration(attempt+1)
}

// ConstantBackoff returns a backoff that always returns the same interval.
func ConstantBackoff(interval time.Duration) BackoffStrategy {
	return &constantBackoff{interval: interval}
}

type constantBackoff struct {
	interval time.Duration
}

func (b *constantBackoff) Delay(_ int) time.Duration {
	return b.interval
}

// jitteredBackoff wraps a BackoffStrategy and adds ±jitter randomness.
type jitteredBackoff struct {
	inner  BackoffStrategy
	jitter float64
	rng    *rand.Rand
}

func withJitter(inner BackoffStrategy, jitter float64) BackoffStrategy {
	if jitter <= 0 {
		return inner
	}
	return &jitteredBackoff{
		inner:  inner,
		jitter: jitter,
		rng:    rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (b *jitteredBackoff) Delay(attempt int) time.Duration {
	base := b.inner.Delay(attempt)
	delta := float64(base) * b.jitter
	offset := (b.rng.Float64()*2 - 1) * delta // [-delta, +delta]
	result := time.Duration(float64(base) + offset)
	if result < 0 {
		return 0
	}
	return result
}
