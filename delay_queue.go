package retrymq

import (
	"container/heap"
	"context"
	"sync"
)

// delayedMessage is a message waiting in the delay queue until NextRetryAt.
type delayedMessage struct {
	msg   *Message
	index int // heap index
}

// delayQueue is a per-partition priority queue that holds messages until their
// NextRetryAt time, then dispatches them to a handler.
type delayQueue struct {
	mu         sync.Mutex
	items      delayHeap
	maxPending int
	clock      Clock
	notify     chan struct{} // signaled when a new earliest item arrives
	closed     chan struct{}
}

func newDelayQueue(maxPending int, clk Clock) *delayQueue {
	dq := &delayQueue{
		maxPending: maxPending,
		clock:      clk,
		notify:     make(chan struct{}, 1),
		closed:     make(chan struct{}),
	}
	heap.Init(&dq.items)
	return dq
}

// Push adds a message to the delay queue. Returns false if the queue is full
// (backpressure signal — caller should stop consuming).
func (dq *delayQueue) Push(msg *Message) bool {
	dq.mu.Lock()
	defer dq.mu.Unlock()

	if dq.items.Len() >= dq.maxPending {
		return false
	}

	dm := &delayedMessage{msg: msg}
	heap.Push(&dq.items, dm)

	// Wake up the dispatch loop if this is the new earliest message
	if dq.items[0] == dm {
		select {
		case dq.notify <- struct{}{}:
		default:
		}
	}
	return true
}

// Run dispatches messages to handler when their NextRetryAt arrives.
// Blocks until ctx is cancelled.
func (dq *delayQueue) Run(ctx context.Context, handler func(*Message)) {
	for {
		dq.mu.Lock()
		if dq.items.Len() == 0 {
			dq.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case <-dq.notify:
				continue
			}
		}

		earliest := dq.items[0]
		delay := earliest.msg.NextRetryAt.Sub(dq.clock.Now())
		dq.mu.Unlock()

		if delay <= 0 {
			dq.mu.Lock()
			if dq.items.Len() == 0 {
				dq.mu.Unlock()
				continue
			}
			dm := heap.Pop(&dq.items).(*delayedMessage)
			dq.mu.Unlock()
			handler(dm.msg)
			continue
		}

		timer := dq.clock.After(delay)
		select {
		case <-ctx.Done():
			return
		case <-timer:
			// Time to process, loop back to pop
		case <-dq.notify:
			// New earlier item arrived, re-evaluate
		}
	}
}

// Drain removes all pending messages from the queue and returns them.
func (dq *delayQueue) Drain() []*Message {
	dq.mu.Lock()
	defer dq.mu.Unlock()

	msgs := make([]*Message, 0, dq.items.Len())
	for dq.items.Len() > 0 {
		dm := heap.Pop(&dq.items).(*delayedMessage)
		msgs = append(msgs, dm.msg)
	}
	return msgs
}

// Len returns the number of pending messages.
func (dq *delayQueue) Len() int {
	dq.mu.Lock()
	defer dq.mu.Unlock()
	return dq.items.Len()
}

// delayHeap implements heap.Interface, ordered by NextRetryAt (earliest first).
type delayHeap []*delayedMessage

func (h delayHeap) Len() int           { return len(h) }
func (h delayHeap) Less(i, j int) bool { return h[i].msg.NextRetryAt.Before(h[j].msg.NextRetryAt) }
func (h delayHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index = i
	h[j].index = j
}

func (h *delayHeap) Push(x interface{}) {
	dm := x.(*delayedMessage)
	dm.index = len(*h)
	*h = append(*h, dm)
}

func (h *delayHeap) Pop() interface{} {
	old := *h
	n := len(old)
	dm := old[n-1]
	old[n-1] = nil
	dm.index = -1
	*h = old[:n-1]
	return dm
}
