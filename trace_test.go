package retrymq

import (
	"context"
	"testing"
)

func TestTraceInjectsNewID(t *testing.T) {
	mw := Trace()

	var capturedCtx context.Context
	handler := func(ctx context.Context, msg *Message) error {
		capturedCtx = ctx
		return nil
	}

	wrapped := mw.apply(handler)
	msg := TestMessage("payload")

	if err := wrapped(context.Background(), msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if msg.TraceID == "" {
		t.Error("TraceID should be set")
	}
	if msg.Headers[HeaderTraceID] == "" {
		t.Error("TraceID header should be set")
	}

	ctxID := TraceIDFromContext(capturedCtx)
	if ctxID != msg.TraceID {
		t.Errorf("context TraceID = %q, msg TraceID = %q", ctxID, msg.TraceID)
	}
}

func TestTracePreservesExistingID(t *testing.T) {
	mw := Trace()

	handler := func(ctx context.Context, msg *Message) error { return nil }
	wrapped := mw.apply(handler)

	msg := TestMessage("payload")
	msg.TraceID = "existing-trace-id"
	msg.Headers[HeaderTraceID] = "existing-trace-id"

	if err := wrapped(context.Background(), msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if msg.TraceID != "existing-trace-id" {
		t.Errorf("TraceID changed to %q, should stay %q", msg.TraceID, "existing-trace-id")
	}
}
