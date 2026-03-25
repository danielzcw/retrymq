package retrymq

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestDelayQueueOrdering(t *testing.T) {
	clk := NewTestClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	dq := newDelayQueue(100, clk)

	dq.Push(&Message{Value: []byte("third"), NextRetryAt: clk.Now().Add(30 * time.Second)})
	dq.Push(&Message{Value: []byte("first"), NextRetryAt: clk.Now().Add(10 * time.Second)})
	dq.Push(&Message{Value: []byte("second"), NextRetryAt: clk.Now().Add(20 * time.Second)})

	msgs := dq.Drain()
	if len(msgs) != 3 {
		t.Fatalf("Drain() returned %d messages, want 3", len(msgs))
	}

	expected := []string{"first", "second", "third"}
	for i, m := range msgs {
		if string(m.Value) != expected[i] {
			t.Errorf("msgs[%d] = %q, want %q", i, m.Value, expected[i])
		}
	}
}

func TestDelayQueueBackpressure(t *testing.T) {
	clk := NewTestClock(time.Now())
	dq := newDelayQueue(2, clk)

	ok1 := dq.Push(&Message{Value: []byte("1"), NextRetryAt: clk.Now()})
	ok2 := dq.Push(&Message{Value: []byte("2"), NextRetryAt: clk.Now()})
	ok3 := dq.Push(&Message{Value: []byte("3"), NextRetryAt: clk.Now()})

	if !ok1 || !ok2 {
		t.Error("first two pushes should succeed")
	}
	if ok3 {
		t.Error("third push should fail (queue full)")
	}

	if dq.Len() != 2 {
		t.Errorf("Len() = %d, want 2", dq.Len())
	}
}

func TestDelayQueueDispatch(t *testing.T) {
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	clk := NewTestClock(baseTime)
	dq := newDelayQueue(100, clk)

	dq.Push(&Message{Value: []byte("msg1"), NextRetryAt: baseTime}) // immediately ready

	var mu sync.Mutex
	var received []string

	ctx, cancel := context.WithCancel(context.Background())

	go dq.Run(ctx, func(msg *Message) {
		mu.Lock()
		received = append(received, string(msg.Value))
		mu.Unlock()
	})

	time.Sleep(50 * time.Millisecond) // give goroutine time to process
	cancel()
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 || received[0] != "msg1" {
		t.Errorf("received = %v, want [msg1]", received)
	}
}

func TestDelayQueueDrainEmpty(t *testing.T) {
	clk := NewTestClock(time.Now())
	dq := newDelayQueue(10, clk)

	msgs := dq.Drain()
	if len(msgs) != 0 {
		t.Errorf("Drain() on empty queue returned %d messages", len(msgs))
	}
}
