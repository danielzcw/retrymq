package retrymq

import (
	"context"

	"github.com/google/uuid"
)

type traceIDKey struct{}

// TraceIDFromContext returns the trace ID from the context, if present.
func TraceIDFromContext(ctx context.Context) string {
	v, _ := ctx.Value(traceIDKey{}).(string)
	return v
}

// Trace returns a middleware that ensures every message has a trace ID.
// If the message already carries X-Retry-TraceID (e.g., from a producer),
// that value is preserved. Otherwise, a new UUID v4 is generated.
// The trace ID is also stored in the context for downstream use.
func Trace() Middleware {
	return MiddlewareFunc(func(next HandlerFunc) HandlerFunc {
		return func(ctx context.Context, msg *Message) error {
			if msg.TraceID == "" {
				msg.TraceID = uuid.NewString()
				msg.Headers[HeaderTraceID] = msg.TraceID
			}
			ctx = context.WithValue(ctx, traceIDKey{}, msg.TraceID)
			return next(ctx, msg)
		}
	})
}
