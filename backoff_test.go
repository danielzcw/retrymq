package retrymq

import (
	"testing"
	"time"
)

func TestExponentialBackoff(t *testing.T) {
	b := ExponentialBackoff(1*time.Second, 2.0, 30*time.Second)

	tests := []struct {
		attempt  int
		expected time.Duration
	}{
		{0, 1 * time.Second},
		{1, 2 * time.Second},
		{2, 4 * time.Second},
		{3, 8 * time.Second},
		{4, 16 * time.Second},
		{5, 30 * time.Second}, // capped
		{6, 30 * time.Second}, // capped
	}

	for _, tt := range tests {
		got := b.Delay(tt.attempt)
		if got != tt.expected {
			t.Errorf("ExponentialBackoff.Delay(%d) = %v, want %v", tt.attempt, got, tt.expected)
		}
	}
}

func TestLinearBackoff(t *testing.T) {
	b := LinearBackoff(5 * time.Second)

	tests := []struct {
		attempt  int
		expected time.Duration
	}{
		{0, 5 * time.Second},
		{1, 10 * time.Second},
		{2, 15 * time.Second},
	}

	for _, tt := range tests {
		got := b.Delay(tt.attempt)
		if got != tt.expected {
			t.Errorf("LinearBackoff.Delay(%d) = %v, want %v", tt.attempt, got, tt.expected)
		}
	}
}

func TestConstantBackoff(t *testing.T) {
	b := ConstantBackoff(3 * time.Second)

	for i := 0; i < 5; i++ {
		got := b.Delay(i)
		if got != 3*time.Second {
			t.Errorf("ConstantBackoff.Delay(%d) = %v, want %v", i, got, 3*time.Second)
		}
	}
}

func TestJitteredBackoff(t *testing.T) {
	inner := ConstantBackoff(10 * time.Second)
	b := withJitter(inner, 0.1)

	min := 9 * time.Second
	max := 11 * time.Second

	for i := 0; i < 100; i++ {
		got := b.Delay(0)
		if got < min || got > max {
			t.Errorf("jitter out of range: got %v, want [%v, %v]", got, min, max)
		}
	}
}

func TestJitterZeroDisabled(t *testing.T) {
	inner := ConstantBackoff(5 * time.Second)
	b := withJitter(inner, 0)

	got := b.Delay(0)
	if got != 5*time.Second {
		t.Errorf("jitter=0 should pass through: got %v, want %v", got, 5*time.Second)
	}
}
