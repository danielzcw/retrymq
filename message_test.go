package retrymq

import (
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func TestFromConsumerMessage(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	cm := &sarama.ConsumerMessage{
		Key:       []byte("order-123"),
		Value:     []byte(`{"id":"123"}`),
		Topic:     "orders",
		Partition: 2,
		Offset:    42,
		Timestamp: now,
		Headers: []*sarama.RecordHeader{
			{Key: []byte(HeaderTraceID), Value: []byte("trace-abc")},
			{Key: []byte(HeaderCount), Value: []byte("2")},
			{Key: []byte(HeaderMaxRetries), Value: []byte("5")},
			{Key: []byte(HeaderOriginalTopic), Value: []byte("orders")},
			{Key: []byte(HeaderErrorType), Value: []byte("timeout")},
		},
	}

	msg := FromConsumerMessage(cm)

	if msg.TraceID != "trace-abc" {
		t.Errorf("TraceID = %q, want %q", msg.TraceID, "trace-abc")
	}
	if msg.RetryCount != 2 {
		t.Errorf("RetryCount = %d, want 2", msg.RetryCount)
	}
	if msg.MaxRetries != 5 {
		t.Errorf("MaxRetries = %d, want 5", msg.MaxRetries)
	}
	if msg.OriginalTopic != "orders" {
		t.Errorf("OriginalTopic = %q, want %q", msg.OriginalTopic, "orders")
	}
	if msg.ErrorType != "timeout" {
		t.Errorf("ErrorType = %q, want %q", msg.ErrorType, "timeout")
	}
	if string(msg.Key) != "order-123" {
		t.Errorf("Key = %q, want %q", msg.Key, "order-123")
	}
}

func TestToProducerMessage(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	msg := &Message{
		Key:           []byte("key-1"),
		Value:         []byte("payload"),
		TraceID:       "trace-xyz",
		RetryCount:    1,
		MaxRetries:    3,
		OriginalTopic: "events",
		FirstFailedAt: now,
		LastError:     "connection refused",
		ErrorType:     "network",
		NextRetryAt:   now.Add(5 * time.Second),
	}

	pm := msg.ToProducerMessage("events.retry")

	if pm.Topic != "events.retry" {
		t.Errorf("Topic = %q, want %q", pm.Topic, "events.retry")
	}

	headers := make(map[string]string)
	for _, h := range pm.Headers {
		headers[string(h.Key)] = string(h.Value)
	}

	if headers[HeaderTraceID] != "trace-xyz" {
		t.Errorf("TraceID header = %q, want %q", headers[HeaderTraceID], "trace-xyz")
	}
	if headers[HeaderCount] != "1" {
		t.Errorf("Count header = %q, want %q", headers[HeaderCount], "1")
	}
	if headers[HeaderVersion] != "1" {
		t.Errorf("Version header = %q, want %q", headers[HeaderVersion], "1")
	}
}

func TestTruncateError(t *testing.T) {
	short := "short error"
	if got := truncateError(short); got != short {
		t.Errorf("truncateError(%q) = %q, want same", short, got)
	}

	long := strings.Repeat("x", 300)
	got := truncateError(long)
	if len(got) != maxErrorLen {
		t.Errorf("truncateError(len=%d) len = %d, want %d", len(long), len(got), maxErrorLen)
	}
}

func TestFromConsumerMessageNoHeaders(t *testing.T) {
	cm := &sarama.ConsumerMessage{
		Value: []byte("hello"),
		Topic: "test",
	}

	msg := FromConsumerMessage(cm)
	if msg.TraceID != "" {
		t.Errorf("TraceID should be empty, got %q", msg.TraceID)
	}
	if msg.RetryCount != 0 {
		t.Errorf("RetryCount should be 0, got %d", msg.RetryCount)
	}
}
