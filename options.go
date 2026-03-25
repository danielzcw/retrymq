package retrymq

import (
	"time"

	"github.com/IBM/sarama"
)

// ConsumerOption configures the Consumer.
type ConsumerOption func(*consumerConfig)

type consumerConfig struct {
	saramaConfig    *sarama.Config
	retryTopic      string
	dlqTopic        string
	maxPendingRetry int
	shutdownTimeout time.Duration
	clock           Clock
}

func defaultConsumerConfig(topic string) *consumerConfig {
	return &consumerConfig{
		saramaConfig:    sarama.NewConfig(),
		retryTopic:      topic + ".retry",
		dlqTopic:        topic + ".dlq",
		maxPendingRetry: 10000,
		shutdownTimeout: 30 * time.Second,
		clock:           defaultClock,
	}
}

// WithSaramaConfig sets a custom Sarama config for TLS/SASL and other settings.
// The same config is shared by the main consumer and the retry consumer.
func WithSaramaConfig(cfg *sarama.Config) ConsumerOption {
	return func(c *consumerConfig) { c.saramaConfig = cfg }
}

// WithRetryTopic overrides the default retry topic name ({topic}.retry).
func WithRetryTopic(topic string) ConsumerOption {
	return func(c *consumerConfig) { c.retryTopic = topic }
}

// WithDLQTopic overrides the default DLQ topic name ({topic}.dlq).
func WithDLQTopic(topic string) ConsumerOption {
	return func(c *consumerConfig) { c.dlqTopic = topic }
}

// WithMaxPendingRetries sets the per-partition delay queue capacity.
// When the queue is full, retry consumption pauses (backpressure).
func WithMaxPendingRetries(n int) ConsumerOption {
	return func(c *consumerConfig) { c.maxPendingRetry = n }
}

// WithShutdownTimeout sets how long Stop() waits before force-killing.
func WithShutdownTimeout(d time.Duration) ConsumerOption {
	return func(c *consumerConfig) { c.shutdownTimeout = d }
}

// withClock sets a custom clock (used by tests).
func withClock(clk Clock) ConsumerOption {
	return func(c *consumerConfig) { c.clock = clk }
}

// RetryOption configures the Retry middleware.
type RetryOption func(*retryConfig)

type retryConfig struct {
	maxRetries int
	backoff    BackoffStrategy
	dlqTopic   string
	jitter     float64
}

func defaultRetryConfig() *retryConfig {
	return &retryConfig{
		maxRetries: 3,
		backoff:    ExponentialBackoff(1*time.Second, 2.0, 30*time.Second),
		jitter:     0.1,
	}
}

// WithMaxRetries sets the maximum number of retry attempts before DLQ.
func WithMaxRetries(n int) RetryOption {
	return func(c *retryConfig) { c.maxRetries = n }
}

// WithBackoff sets the backoff strategy for computing retry delays.
func WithBackoff(b BackoffStrategy) RetryOption {
	return func(c *retryConfig) { c.backoff = b }
}

// WithDLQ sets the DLQ topic name for this retry middleware.
func WithDLQ(topic string) RetryOption {
	return func(c *retryConfig) { c.dlqTopic = topic }
}

// WithJitter sets the jitter fraction (e.g., 0.1 = ±10%) on backoff delays.
// Set to 0 to disable jitter.
func WithJitter(fraction float64) RetryOption {
	return func(c *retryConfig) { c.jitter = fraction }
}
