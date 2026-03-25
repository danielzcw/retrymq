package retrymq

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/IBM/sarama"
)

// HandlerFunc processes a single message. Return nil on success, or an error
// to trigger retry/DLQ logic.
type HandlerFunc func(ctx context.Context, msg *Message) error

// Middleware wraps a HandlerFunc to add cross-cutting behavior.
// Middlewares are applied in onion order: the first Use()'d middleware is the outermost.
//
// Middlewares MUST be safe for concurrent use — Sarama calls ConsumeClaim
// from multiple goroutines (one per partition).
type Middleware interface {
	apply(next HandlerFunc) HandlerFunc
}

// MiddlewareFunc adapts a plain function to the Middleware interface.
type MiddlewareFunc func(next HandlerFunc) HandlerFunc

func (f MiddlewareFunc) apply(next HandlerFunc) HandlerFunc { return f(next) }

// Consumer is the main entry point. It wraps a Sarama consumer group with
// middleware-based retry, DLQ, and tracing support.
type Consumer struct {
	brokers     []string
	groupID     string
	topic       string
	cfg         *consumerConfig
	middlewares []Middleware
	handler     HandlerFunc

	client   sarama.ConsumerGroup
	producer sarama.SyncProducer

	retryClient sarama.ConsumerGroup

	cancel  context.CancelFunc
	wg      sync.WaitGroup
	stopped chan struct{}
}

// NewConsumer creates a new Consumer for the given topic.
func NewConsumer(brokers []string, groupID, topic string, opts ...ConsumerOption) *Consumer {
	cfg := defaultConsumerConfig(topic)
	for _, o := range opts {
		o(cfg)
	}

	cfg.saramaConfig.Consumer.Return.Errors = true
	cfg.saramaConfig.Consumer.Offsets.Initial = sarama.OffsetNewest
	cfg.saramaConfig.Producer.Return.Successes = true
	cfg.saramaConfig.Producer.RequiredAcks = sarama.WaitForAll
	cfg.saramaConfig.Producer.Retry.Max = 3

	return &Consumer{
		brokers: brokers,
		groupID: groupID,
		topic:   topic,
		cfg:     cfg,
		stopped: make(chan struct{}),
	}
}

// Use registers a middleware. Middlewares execute in onion order:
// the first registered middleware is the outermost wrapper.
func (c *Consumer) Use(mw Middleware) {
	c.middlewares = append(c.middlewares, mw)
}

// Handle sets the message handler function.
func (c *Consumer) Handle(fn HandlerFunc) {
	c.handler = fn
}

// Start begins consuming messages. It blocks until ctx is cancelled or Stop() is called.
func (c *Consumer) Start(ctx context.Context) error {
	if c.handler == nil {
		return fmt.Errorf("retrymq: handler not set, call Handle() before Start()")
	}

	producer, err := sarama.NewSyncProducer(c.brokers, c.cfg.saramaConfig)
	if err != nil {
		return fmt.Errorf("retrymq: failed to create producer: %w", err)
	}
	c.producer = producer

	// Wire lazy retry middlewares with the real producer
	for _, mw := range c.middlewares {
		if lazy, ok := mw.(*lazyRetryMiddleware); ok {
			lazy.wire(c.producer, c.cfg.retryTopic, c.cfg.dlqTopic, c.cfg.clock)
		}
	}

	chain := c.buildChain()

	client, err := sarama.NewConsumerGroup(c.brokers, c.groupID, c.cfg.saramaConfig)
	if err != nil {
		_ = producer.Close()
		return fmt.Errorf("retrymq: failed to create consumer group: %w", err)
	}
	c.client = client

	ctx, c.cancel = context.WithCancel(ctx)

	// Start main consumer
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.consumeLoop(ctx, c.client, []string{c.topic}, chain)
	}()

	// Start retry consumer
	retryClient, err := sarama.NewConsumerGroup(c.brokers, c.groupID+".retry", c.cfg.saramaConfig)
	if err != nil {
		log.Printf("retrymq: failed to create retry consumer group: %v (retries will not work)", err)
	} else {
		c.retryClient = retryClient
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.runRetryConsumer(ctx, chain)
		}()
	}

	// Consume errors
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case err, ok := <-client.Errors():
				if !ok {
					return
				}
				log.Printf("retrymq: consumer error: %v", err)
			}
		}
	}()

	c.wg.Wait()
	close(c.stopped)
	return nil
}

// Stop gracefully shuts down the consumer.
func (c *Consumer) Stop() {
	if c.cancel != nil {
		c.cancel()
	}

	done := make(chan struct{})
	go func() {
		c.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(c.cfg.shutdownTimeout):
		log.Printf("retrymq: shutdown timeout exceeded, forcing exit")
	}

	if c.client != nil {
		_ = c.client.Close()
	}
	if c.retryClient != nil {
		_ = c.retryClient.Close()
	}
	if c.producer != nil {
		_ = c.producer.Close()
	}
}

// buildChain applies middlewares in onion order around the handler,
// with panic recovery as the outermost layer.
func (c *Consumer) buildChain() HandlerFunc {
	h := c.handler
	for i := len(c.middlewares) - 1; i >= 0; i-- {
		h = c.middlewares[i].apply(h)
	}
	return panicRecovery(h)
}

func panicRecovery(next HandlerFunc) HandlerFunc {
	return func(ctx context.Context, msg *Message) (retErr error) {
		defer func() {
			if r := recover(); r != nil {
				retErr = fmt.Errorf("retrymq: handler panicked: %v", r)
			}
		}()
		return next(ctx, msg)
	}
}

func (c *Consumer) consumeLoop(ctx context.Context, client sarama.ConsumerGroup, topics []string, chain HandlerFunc) {
	handler := &consumerGroupHandler{chain: chain}
	for {
		if err := client.Consume(ctx, topics, handler); err != nil {
			log.Printf("retrymq: consume error: %v", err)
		}
		if ctx.Err() != nil {
			return
		}
	}
}

func (c *Consumer) runRetryConsumer(ctx context.Context, chain HandlerFunc) {
	queues := &sync.Map{} // partition -> *delayQueue

	retryHandler := &retryConsumerGroupHandler{
		chain:       chain,
		queues:      queues,
		maxPending:  c.cfg.maxPendingRetry,
		clock:       c.cfg.clock,
		producer:    c.producer,
		retryTopic:  c.cfg.retryTopic,
	}

	for {
		if err := c.retryClient.Consume(ctx, []string{c.cfg.retryTopic}, retryHandler); err != nil {
			log.Printf("retrymq: retry consume error: %v", err)
		}
		if ctx.Err() != nil {
			// Graceful shutdown: flush all delay queues
			queues.Range(func(_, value interface{}) bool {
				dq := value.(*delayQueue)
				msgs := dq.Drain()
				if len(msgs) > 0 {
					if err := flushToRetryTopic(c.producer, c.cfg.retryTopic, msgs); err != nil {
						log.Printf("retrymq: failed to flush delay queue on shutdown: %v", err)
					}
				}
				return true
			})
			return
		}
	}
}

// consumerGroupHandler implements sarama.ConsumerGroupHandler for the main consumer.
type consumerGroupHandler struct {
	chain HandlerFunc
}

func (h *consumerGroupHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }
func (h *consumerGroupHandler) Cleanup(_ sarama.ConsumerGroupSession) error { return nil }

func (h *consumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for msg := range claim.Messages() {
		m := FromConsumerMessage(msg)
		err := h.chain(session.Context(), m)
		if err != nil {
			log.Printf("retrymq: unhandled error for topic=%s partition=%d offset=%d: %v",
				msg.Topic, msg.Partition, msg.Offset, err)
		}
		session.MarkMessage(msg, "")
	}
	return nil
}

// retryConsumerGroupHandler implements sarama.ConsumerGroupHandler for the retry consumer.
// It uses per-partition delay queues to defer message processing until NextRetryAt.
type retryConsumerGroupHandler struct {
	chain      HandlerFunc
	queues     *sync.Map
	maxPending int
	clock      Clock
	producer   sarama.SyncProducer
	retryTopic string
}

func (h *retryConsumerGroupHandler) Setup(_ sarama.ConsumerGroupSession) error   { return nil }

func (h *retryConsumerGroupHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	// Flush pending delay queues on rebalance
	h.queues.Range(func(key, value interface{}) bool {
		dq := value.(*delayQueue)
		msgs := dq.Drain()
		if len(msgs) > 0 {
			if err := flushToRetryTopic(h.producer, h.retryTopic, msgs); err != nil {
				log.Printf("retrymq: failed to flush delay queue on rebalance: %v", err)
			}
		}
		h.queues.Delete(key)
		return true
	})
	return nil
}

func (h *retryConsumerGroupHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	partKey := claim.Partition()

	dq := newDelayQueue(h.maxPending, h.clock)
	h.queues.Store(partKey, dq)

	ctx := session.Context()

	// Dispatch goroutine: processes messages when their delay expires
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		dq.Run(ctx, func(msg *Message) {
			err := h.chain(ctx, msg)
			if err != nil {
				log.Printf("retrymq: retry handler error for trace=%s: %v", msg.TraceID, err)
			}
			if msg.consumerMsg != nil {
				session.MarkMessage(msg.consumerMsg, "")
			}
		})
	}()

	for msg := range claim.Messages() {
		m := FromConsumerMessage(msg)
		if !dq.Push(m) {
			// Backpressure: queue full, wait and retry
			for !dq.Push(m) {
				select {
				case <-ctx.Done():
					wg.Wait()
					return nil
				case <-h.clock.After(100 * time.Millisecond):
				}
			}
		}
	}

	wg.Wait()
	return nil
}
