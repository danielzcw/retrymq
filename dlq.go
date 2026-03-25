package retrymq

import (
	"context"
	"fmt"
	"time"

	"github.com/IBM/sarama"
)

// dlqSender encapsulates producing messages to a dead letter queue topic.
type dlqSender struct {
	producer sarama.SyncProducer
	topic    string
	clock    Clock
}

func newDLQSender(producer sarama.SyncProducer, topic string, clk Clock) *dlqSender {
	return &dlqSender{producer: producer, topic: topic, clock: clk}
}

// Send publishes a message to the DLQ topic, preserving all retry headers
// and the original payload. Returns an error if the produce fails.
func (d *dlqSender) Send(ctx context.Context, msg *Message, lastErr error) error {
	msg.LastError = lastErr.Error()
	if msg.OriginalTopic == "" {
		msg.OriginalTopic = msg.Topic
	}

	pm := msg.ToProducerMessage(d.topic)
	_, _, err := d.producer.SendMessage(pm)
	if err != nil {
		return fmt.Errorf("retrymq: failed to send to DLQ %s: %w", d.topic, err)
	}
	return nil
}

// SendToDLQ returns a middleware that immediately sends failed messages to DLQ
// without retrying. Useful for non-retryable errors (e.g., validation failures).
func SendToDLQ() RetryOption {
	return WithMaxRetries(0)
}

// retryProducer encapsulates producing messages to the retry topic.
type retryProducer struct {
	producer sarama.SyncProducer
	topic    string
	clock    Clock
}

func newRetryProducer(producer sarama.SyncProducer, topic string, clk Clock) *retryProducer {
	return &retryProducer{producer: producer, topic: topic, clock: clk}
}

// Send publishes a message to the retry topic with updated retry headers.
func (r *retryProducer) Send(msg *Message, retryCount int, maxRetries int, backoff BackoffStrategy, lastErr error, errorType string) error {
	now := r.clock.Now()

	if msg.OriginalTopic == "" {
		msg.OriginalTopic = msg.Topic
	}
	if msg.FirstFailedAt.IsZero() {
		msg.FirstFailedAt = now
	}

	msg.RetryCount = retryCount
	msg.MaxRetries = maxRetries
	msg.LastError = truncateError(lastErr.Error())
	msg.ErrorType = errorType
	msg.NextRetryAt = now.Add(backoff.Delay(retryCount - 1))

	pm := msg.ToProducerMessage(r.topic)
	_, _, err := r.producer.SendMessage(pm)
	if err != nil {
		return fmt.Errorf("retrymq: failed to send to retry topic %s: %w", r.topic, err)
	}
	return nil
}

// flushToRetryTopic produces a batch of messages back to the retry topic
// during graceful shutdown. Messages retain their existing headers.
func flushToRetryTopic(producer sarama.SyncProducer, topic string, msgs []*Message) error {
	if len(msgs) == 0 {
		return nil
	}

	pmsgs := make([]*sarama.ProducerMessage, len(msgs))
	for i, m := range msgs {
		if m.NextRetryAt.IsZero() {
			m.NextRetryAt = time.Now()
		}
		pmsgs[i] = m.ToProducerMessage(topic)
	}

	return producer.SendMessages(pmsgs)
}
