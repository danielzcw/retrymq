package retrymq

import (
	"strconv"
	"time"

	"github.com/IBM/sarama"
)

const (
	HeaderVersion       = "X-Retry-V"
	HeaderTraceID       = "X-Retry-TraceID"
	HeaderCount         = "X-Retry-Count"
	HeaderMaxRetries    = "X-Retry-MaxRetries"
	HeaderFirstFailedAt = "X-Retry-FirstFailedAt"
	HeaderLastError     = "X-Retry-LastError"
	HeaderErrorType     = "X-Retry-ErrorType"
	HeaderOriginalTopic = "X-Retry-OriginalTopic"
	HeaderNextRetryAt   = "X-Retry-NextRetryAt"

	headerSchemaVersion = "1"
	maxErrorLen         = 256
)

// Message wraps a Kafka message with retry metadata parsed from headers.
type Message struct {
	Key            []byte
	Value          []byte
	Topic          string
	Partition      int32
	Offset         int64
	Headers        map[string]string
	Timestamp      time.Time
	TraceID        string
	RetryCount     int
	MaxRetries     int
	FirstFailedAt  time.Time
	LastError      string
	ErrorType      string
	OriginalTopic  string
	NextRetryAt    time.Time
	consumerMsg    *sarama.ConsumerMessage
}

// FromConsumerMessage converts a Sarama message to a retrymq Message,
// parsing all X-Retry-* headers.
func FromConsumerMessage(cm *sarama.ConsumerMessage) *Message {
	m := &Message{
		Key:         cm.Key,
		Value:       cm.Value,
		Topic:       cm.Topic,
		Partition:   cm.Partition,
		Offset:      cm.Offset,
		Timestamp:   cm.Timestamp,
		Headers:     make(map[string]string, len(cm.Headers)),
		consumerMsg: cm,
	}

	for _, h := range cm.Headers {
		m.Headers[string(h.Key)] = string(h.Value)
	}

	m.TraceID = m.Headers[HeaderTraceID]
	m.RetryCount, _ = strconv.Atoi(m.Headers[HeaderCount])
	m.MaxRetries, _ = strconv.Atoi(m.Headers[HeaderMaxRetries])
	m.FirstFailedAt, _ = time.Parse(time.RFC3339, m.Headers[HeaderFirstFailedAt])
	m.LastError = m.Headers[HeaderLastError]
	m.ErrorType = m.Headers[HeaderErrorType]
	m.OriginalTopic = m.Headers[HeaderOriginalTopic]
	m.NextRetryAt, _ = time.Parse(time.RFC3339, m.Headers[HeaderNextRetryAt])

	return m
}

// ToProducerMessage converts a retrymq Message to a Sarama producer message
// with all retry headers serialized.
func (m *Message) ToProducerMessage(topic string) *sarama.ProducerMessage {
	headers := []sarama.RecordHeader{
		{Key: []byte(HeaderVersion), Value: []byte(headerSchemaVersion)},
		{Key: []byte(HeaderTraceID), Value: []byte(m.TraceID)},
		{Key: []byte(HeaderCount), Value: []byte(strconv.Itoa(m.RetryCount))},
		{Key: []byte(HeaderMaxRetries), Value: []byte(strconv.Itoa(m.MaxRetries))},
		{Key: []byte(HeaderOriginalTopic), Value: []byte(m.OriginalTopic)},
	}

	if !m.FirstFailedAt.IsZero() {
		headers = append(headers, sarama.RecordHeader{
			Key: []byte(HeaderFirstFailedAt), Value: []byte(m.FirstFailedAt.Format(time.RFC3339)),
		})
	}
	if m.LastError != "" {
		headers = append(headers, sarama.RecordHeader{
			Key: []byte(HeaderLastError), Value: []byte(truncateError(m.LastError)),
		})
	}
	if m.ErrorType != "" {
		headers = append(headers, sarama.RecordHeader{
			Key: []byte(HeaderErrorType), Value: []byte(m.ErrorType),
		})
	}
	if !m.NextRetryAt.IsZero() {
		headers = append(headers, sarama.RecordHeader{
			Key: []byte(HeaderNextRetryAt), Value: []byte(m.NextRetryAt.Format(time.RFC3339)),
		})
	}

	pm := &sarama.ProducerMessage{
		Topic:   topic,
		Value:   sarama.ByteEncoder(m.Value),
		Headers: headers,
	}
	if m.Key != nil {
		pm.Key = sarama.ByteEncoder(m.Key)
	}
	return pm
}

func truncateError(s string) string {
	if len(s) <= maxErrorLen {
		return s
	}
	return s[:maxErrorLen]
}
