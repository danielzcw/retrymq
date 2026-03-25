package retrymq

import (
	"context"
	"fmt"

	"github.com/IBM/sarama"
)

// retryMiddleware implements the core retry logic: on handler error, produce to
// retry topic or DLQ depending on retry count.
type retryMiddleware struct {
	cfg       *retryConfig
	producer  *retryProducer
	dlq       *dlqSender
	backoff   BackoffStrategy
}

func newRetryMiddleware(cfg *retryConfig, syncProducer sarama.SyncProducer, retryTopic, dlqTopic string, clk Clock) *retryMiddleware {
	finalDLQ := dlqTopic
	if cfg.dlqTopic != "" {
		finalDLQ = cfg.dlqTopic
	}

	backoff := BackoffStrategy(cfg.backoff)
	if cfg.jitter > 0 {
		backoff = withJitter(backoff, cfg.jitter)
	}

	return &retryMiddleware{
		cfg:      cfg,
		producer: newRetryProducer(syncProducer, retryTopic, clk),
		dlq:      newDLQSender(syncProducer, finalDLQ, clk),
		backoff:  backoff,
	}
}

// Wrap returns the middleware function that wraps a handler with retry logic.
func (rm *retryMiddleware) Wrap(next HandlerFunc) HandlerFunc {
	return func(ctx context.Context, msg *Message) error {
		err := next(ctx, msg)
		if err == nil {
			return nil
		}

		nextCount := msg.RetryCount + 1

		if rm.cfg.maxRetries <= 0 || nextCount > rm.cfg.maxRetries {
			dlqErr := rm.dlq.Send(ctx, msg, err)
			if dlqErr != nil {
				return fmt.Errorf("retrymq: handler failed (%w) and DLQ send failed: %v", err, dlqErr)
			}
			return nil // successfully sent to DLQ, considered handled
		}

		produceErr := rm.producer.Send(msg, nextCount, rm.cfg.maxRetries, rm.backoff, err, msg.ErrorType)
		if produceErr != nil {
			return fmt.Errorf("retrymq: handler failed (%w) and retry produce failed: %v", err, produceErr)
		}
		return nil // successfully sent to retry topic, considered handled
	}
}

// DefaultRetry returns a middleware with sensible defaults:
// 3 retries, exponential backoff (1s base, 2x multiplier, 30s cap), ±10% jitter.
func DefaultRetry() Middleware {
	return Retry()
}

// Retry returns a configurable retry middleware.
// The middleware is lazy-initialized: it stores the config and gets wired to a
// producer when the consumer starts. During the Start() phase, the consumer
// calls buildRetryMiddleware to inject the Sarama producer.
func Retry(opts ...RetryOption) Middleware {
	cfg := defaultRetryConfig()
	for _, o := range opts {
		o(cfg)
	}
	return &lazyRetryMiddleware{cfg: cfg}
}

// lazyRetryMiddleware stores the config until the consumer wires it with a producer.
// It implements Middleware by acting as a sentinel that Consumer.Start() recognizes.
type lazyRetryMiddleware struct {
	cfg  *retryConfig
	real *retryMiddleware
}

// lazyRetryMiddleware implements Middleware interface via a type assertion sentinel.
// The consumer inspects registered middlewares; if it finds a *lazyRetryMiddleware,
// it injects the producer and replaces it with the real middleware.
func (l *lazyRetryMiddleware) apply(next HandlerFunc) HandlerFunc {
	if l.real != nil {
		return l.real.Wrap(next)
	}
	// Fallback: if not wired (e.g., in TestConsumer), behave as pass-through
	return next
}

// wire injects the Sarama producer and builds the real retry middleware.
func (l *lazyRetryMiddleware) wire(producer sarama.SyncProducer, retryTopic, dlqTopic string, clk Clock) {
	l.real = newRetryMiddleware(l.cfg, producer, retryTopic, dlqTopic, clk)
}
