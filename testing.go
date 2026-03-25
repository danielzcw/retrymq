package retrymq

import (
	"context"
	"sync/atomic"
	"time"
)

// TestClock is a controllable clock for testing. All delays are skipped by default.
type TestClock struct {
	now time.Time
}

// NewTestClock returns a clock pinned to the given time.
func NewTestClock(t time.Time) *TestClock {
	return &TestClock{now: t}
}

func (c *TestClock) Now() time.Time { return c.now }

func (c *TestClock) After(_ time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	ch <- c.now
	return ch
}

// Advance moves the clock forward by d.
func (c *TestClock) Advance(d time.Duration) { c.now = c.now.Add(d) }

// TestResult captures the outcome of processing a message through the
// middleware chain, including all retry attempts.
type TestResult struct {
	RetryCount   int
	SentToDLQ    bool
	ErrorType    string
	FinalError   error
	RetryHistory []RetryAttempt
}

// RetryAttempt records a single retry attempt.
type RetryAttempt struct {
	Attempt   int
	Error     error
	Timestamp time.Time
}

// TestMetrics tracks aggregate counts during testing.
type TestMetrics struct {
	SuccessTotal int64
	RetryTotal   int64
	DLQTotal     int64
}

// TestConsumer is an in-memory consumer for unit testing.
// It executes the full middleware chain synchronously without a real Kafka broker.
type TestConsumer struct {
	middlewares []Middleware
	handler     HandlerFunc
	clock       Clock
	retryConfig *retryConfig
	metrics     TestMetrics
}

// TestConsumerOption configures a TestConsumer.
type TestConsumerOption func(*TestConsumer)

// WithTestClock injects a controllable clock. If not set, all delays are
// skipped using a default TestClock.
func WithTestClock(clk Clock) TestConsumerOption {
	return func(tc *TestConsumer) { tc.clock = clk }
}

// NewTestConsumer creates an in-memory consumer for testing.
func NewTestConsumer(opts ...TestConsumerOption) *TestConsumer {
	tc := &TestConsumer{
		clock: NewTestClock(time.Now()),
	}
	for _, o := range opts {
		o(tc)
	}
	return tc
}

// Use registers a middleware on the test consumer.
func (tc *TestConsumer) Use(mw Middleware) {
	if lazy, ok := mw.(*lazyRetryMiddleware); ok {
		tc.retryConfig = lazy.cfg
	}
	tc.middlewares = append(tc.middlewares, mw)
}

// Handle sets the message handler.
func (tc *TestConsumer) Handle(fn HandlerFunc) {
	tc.handler = fn
}

// Send processes a message through the full middleware chain, simulating
// all retry rounds synchronously. Returns the final result.
func (tc *TestConsumer) Send(msg *Message) *TestResult {
	if tc.handler == nil {
		panic("retrymq: TestConsumer.Handle() not called")
	}

	cfg := tc.retryConfig
	if cfg == nil {
		cfg = defaultRetryConfig()
	}

	backoff := BackoffStrategy(cfg.backoff)
	if cfg.jitter > 0 {
		backoff = withJitter(backoff, cfg.jitter)
	}

	result := &TestResult{}
	ctx := context.Background()

	// Build chain without retry middleware (we simulate retry ourselves)
	chain := tc.handler
	for i := len(tc.middlewares) - 1; i >= 0; i-- {
		if _, ok := tc.middlewares[i].(*lazyRetryMiddleware); ok {
			continue // skip retry middleware, we handle retries manually
		}
		chain = tc.middlewares[i].apply(chain)
	}
	chain = panicRecovery(chain)

	for attempt := 0; ; attempt++ {
		msg.RetryCount = attempt
		err := chain(ctx, msg)

		if err == nil {
			atomic.AddInt64(&tc.metrics.SuccessTotal, 1)
			result.FinalError = nil
			return result
		}

		result.RetryHistory = append(result.RetryHistory, RetryAttempt{
			Attempt:   attempt,
			Error:     err,
			Timestamp: tc.clock.Now(),
		})
		result.RetryCount = attempt + 1
		result.FinalError = err

		if attempt+1 > cfg.maxRetries || cfg.maxRetries <= 0 {
			result.SentToDLQ = true
			result.ErrorType = msg.ErrorType
			atomic.AddInt64(&tc.metrics.DLQTotal, 1)
			return result
		}

		atomic.AddInt64(&tc.metrics.RetryTotal, 1)

		msg.LastError = truncateError(err.Error())
		if msg.FirstFailedAt.IsZero() {
			msg.FirstFailedAt = tc.clock.Now()
		}
		delay := backoff.Delay(attempt)
		msg.NextRetryAt = tc.clock.Now().Add(delay)
	}
}

// Metrics returns aggregate test metrics.
func (tc *TestConsumer) Metrics() TestMetrics {
	return TestMetrics{
		SuccessTotal: atomic.LoadInt64(&tc.metrics.SuccessTotal),
		RetryTotal:   atomic.LoadInt64(&tc.metrics.RetryTotal),
		DLQTotal:     atomic.LoadInt64(&tc.metrics.DLQTotal),
	}
}

// TestMessage creates a Message with the given payload for testing.
func TestMessage(payload string) *Message {
	return &Message{
		Value:   []byte(payload),
		Topic:   "test-topic",
		Headers: make(map[string]string),
	}
}
