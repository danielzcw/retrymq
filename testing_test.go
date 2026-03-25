package retrymq

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestTestConsumerSuccessPath(t *testing.T) {
	tc := NewTestConsumer()
	tc.Use(Trace())
	tc.Use(DefaultRetry())

	tc.Handle(func(ctx context.Context, msg *Message) error {
		return nil
	})

	result := tc.Send(TestMessage("hello"))

	if result.RetryCount != 0 {
		t.Errorf("RetryCount = %d, want 0", result.RetryCount)
	}
	if result.SentToDLQ {
		t.Error("should not be sent to DLQ")
	}
	if result.FinalError != nil {
		t.Errorf("FinalError = %v, want nil", result.FinalError)
	}

	m := tc.Metrics()
	if m.SuccessTotal != 1 {
		t.Errorf("SuccessTotal = %d, want 1", m.SuccessTotal)
	}
}

func TestTestConsumerRetryThenSuccess(t *testing.T) {
	tc := NewTestConsumer()
	tc.Use(DefaultRetry())

	callCount := 0
	tc.Handle(func(ctx context.Context, msg *Message) error {
		callCount++
		if callCount <= 2 {
			return errors.New("transient error")
		}
		return nil
	})

	result := tc.Send(TestMessage("retry-me"))

	if result.RetryCount != 2 {
		t.Errorf("RetryCount = %d, want 2", result.RetryCount)
	}
	if result.SentToDLQ {
		t.Error("should not be sent to DLQ")
	}
	if len(result.RetryHistory) != 2 {
		t.Errorf("RetryHistory len = %d, want 2", len(result.RetryHistory))
	}

	m := tc.Metrics()
	if m.RetryTotal != 2 {
		t.Errorf("RetryTotal = %d, want 2", m.RetryTotal)
	}
	if m.SuccessTotal != 1 {
		t.Errorf("SuccessTotal = %d, want 1", m.SuccessTotal)
	}
}

func TestTestConsumerExhaustsRetriesSentToDLQ(t *testing.T) {
	tc := NewTestConsumer()
	tc.Use(Retry(WithMaxRetries(2)))

	tc.Handle(func(ctx context.Context, msg *Message) error {
		return errors.New("permanent failure")
	})

	result := tc.Send(TestMessage("doomed"))

	if !result.SentToDLQ {
		t.Error("should be sent to DLQ")
	}
	if result.RetryCount != 3 {
		t.Errorf("RetryCount = %d, want 3 (initial + 2 retries)", result.RetryCount)
	}
	if len(result.RetryHistory) != 3 {
		t.Errorf("RetryHistory len = %d, want 3", len(result.RetryHistory))
	}

	m := tc.Metrics()
	if m.DLQTotal != 1 {
		t.Errorf("DLQTotal = %d, want 1", m.DLQTotal)
	}
}

func TestTestConsumerWithCustomClock(t *testing.T) {
	clk := NewTestClock(time.Date(2026, 3, 25, 12, 0, 0, 0, time.UTC))
	tc := NewTestConsumer(WithTestClock(clk))
	tc.Use(DefaultRetry())

	tc.Handle(func(ctx context.Context, msg *Message) error {
		return errors.New("fail")
	})

	result := tc.Send(TestMessage("timed"))

	if result.SentToDLQ != true {
		t.Error("should be sent to DLQ")
	}
	for _, attempt := range result.RetryHistory {
		if !attempt.Timestamp.Equal(clk.Now()) {
			t.Errorf("attempt timestamp = %v, want %v", attempt.Timestamp, clk.Now())
		}
	}
}

func TestTestConsumerPanicRecovery(t *testing.T) {
	tc := NewTestConsumer()
	tc.Use(DefaultRetry())

	tc.Handle(func(ctx context.Context, msg *Message) error {
		panic("handler exploded")
	})

	result := tc.Send(TestMessage("panic-msg"))

	if !result.SentToDLQ {
		t.Error("panicked handler should result in DLQ")
	}
	if result.FinalError == nil {
		t.Error("FinalError should capture the panic")
	}
}

func TestTestConsumerZeroRetries(t *testing.T) {
	tc := NewTestConsumer()
	tc.Use(Retry(WithMaxRetries(0)))

	tc.Handle(func(ctx context.Context, msg *Message) error {
		return errors.New("no retries allowed")
	})

	result := tc.Send(TestMessage("direct-dlq"))

	if !result.SentToDLQ {
		t.Error("maxRetries=0 should go directly to DLQ")
	}
	if result.RetryCount != 1 {
		t.Errorf("RetryCount = %d, want 1", result.RetryCount)
	}
}

func TestTestMessage(t *testing.T) {
	msg := TestMessage("test payload")

	if string(msg.Value) != "test payload" {
		t.Errorf("Value = %q, want %q", msg.Value, "test payload")
	}
	if msg.Topic != "test-topic" {
		t.Errorf("Topic = %q, want %q", msg.Topic, "test-topic")
	}
	if msg.Headers == nil {
		t.Error("Headers should be initialized")
	}
}
