# retrymq

A Go library for Kafka message retry with exponential backoff, dead letter queues, and built-in message tracing. One line to integrate, five minutes to diagnose any incident.

## Features

- **One-line setup** — `consumer.Use(retrymq.DefaultRetry())` gives you exponential backoff + DLQ
- **Full message tracing** — every message carries a trace ID through its entire retry lifecycle
- **Non-blocking retries** — failed messages go to a retry topic, main consumption is never stalled
- **Configurable backoff** — exponential, linear, or constant with ±jitter
- **Per-partition delay queue** — in-memory priority queue with backpressure protection
- **Built-in test support** — `TestConsumer` runs the full middleware chain without Kafka

## Quick Start

```go
consumer := retrymq.NewConsumer(brokers, "my-group", "orders")
consumer.Use(retrymq.Trace())
consumer.Use(retrymq.DefaultRetry()) // 3 retries, exponential backoff, auto DLQ

consumer.Handle(func(ctx context.Context, msg *retrymq.Message) error {
    fmt.Printf("[trace=%s] %s\n", msg.TraceID, msg.Value)
    return processOrder(ctx, msg.Value)
})

consumer.Start(ctx)
```

## Custom Retry Strategy

```go
consumer.Use(retrymq.Retry(
    retrymq.WithMaxRetries(5),
    retrymq.WithBackoff(retrymq.ExponentialBackoff(
        2*time.Second,   // initial delay
        2.0,             // multiplier
        60*time.Second,  // max delay
    )),
    retrymq.WithDLQ("orders.custom-dlq"),
    retrymq.WithJitter(0.2), // ±20% randomness
))
```

## Testing Without Kafka

```go
func TestOrderProcessing(t *testing.T) {
    tc := retrymq.NewTestConsumer()
    tc.Use(retrymq.DefaultRetry())

    tc.Handle(func(ctx context.Context, msg *retrymq.Message) error {
        return errors.New("simulated failure")
    })

    result := tc.Send(retrymq.TestMessage(`{"id":"123"}`))

    assert.True(t, result.SentToDLQ)
    assert.Equal(t, 3, result.RetryCount)
    assert.Equal(t, 1, tc.Metrics().DLQTotal)
}
```

## Message Headers

Every retried message carries these Kafka headers for full lifecycle tracing:

| Header | Description |
|--------|-------------|
| `X-Retry-TraceID` | UUID v4, stable across all retries |
| `X-Retry-Count` | Current retry attempt number |
| `X-Retry-MaxRetries` | Configured maximum retries |
| `X-Retry-FirstFailedAt` | Timestamp of the first failure |
| `X-Retry-LastError` | Last error message (truncated to 256 bytes) |
| `X-Retry-OriginalTopic` | The topic the message originally came from |
| `X-Retry-NextRetryAt` | When the next retry is scheduled |

## Architecture

```
Main Consumer (group: my-group)
  msg → [Trace] → [Retry] → [Handler]
                      │
                 on error: produce to {topic}.retry
                      │
                      ▼
Retry Consumer (group: my-group.retry)
  retry msg → delay queue (per-partition, in-memory)
                 │
            timer fires → re-run handler
                 │
          ┌──────┴──────┐
       success        still failing?
       commit         count < max → retry again
                      count >= max → send to {topic}.dlq
```

## Defaults

`DefaultRetry()` is equivalent to:

```go
Retry(
    WithMaxRetries(3),
    WithBackoff(ExponentialBackoff(1*time.Second, 2.0, 30*time.Second)),
    WithDLQ("{topic}.dlq"),
    WithJitter(0.1),
)
```

## Configuration

| Option | Default | Description |
|--------|---------|-------------|
| `WithMaxRetries(n)` | 3 | Max retry attempts before DLQ |
| `WithBackoff(b)` | Exponential 1s/2x/30s | Backoff strategy |
| `WithDLQ(topic)` | `{topic}.dlq` | DLQ topic name |
| `WithJitter(f)` | 0.1 (±10%) | Backoff jitter fraction |
| `WithMaxPendingRetries(n)` | 10000 | Per-partition delay queue capacity |
| `WithShutdownTimeout(d)` | 30s | Graceful shutdown timeout |
| `WithSaramaConfig(cfg)` | default | Custom Sarama config (TLS/SASL) |

## Requirements

- Go 1.21+
- Apache Kafka (any version supporting consumer groups)
- IBM/sarama

## License

MIT
