package metrics

import (
	"context"
	"fmt"
	"net/http"
)

// Trace represents an active trace that can contain multiple spans and attributes.
type Trace interface {
	// StartSpan starts a new span within the trace
	StartSpan(name string) Span

	// AddAttribute adds a key-value attribute to the trace
	AddAttribute(key string, value interface{})

	// OnError records an error on the trace
	OnError(err error)

	// SetRequest sets HTTP request information on the trace
	SetRequest(r Request)

	// SetResponse sets the HTTP response writer for the trace
	SetResponse(w http.ResponseWriter) http.ResponseWriter

	// End completes the trace
	End()
}

// Span represents a timed span within a trace for tracing individual operations.
type Span interface {
	// AddAttribute adds a key-value attribute to the span
	AddAttribute(key string, value interface{})

	// End completes the span
	End()
}

// ContextEnricher is an optional interface that traces can implement to add
// provider-specific data to the context. This is used by instrumentation
// libraries (e.g., nrpgx) that look for transactions using their own context keys.
type ContextEnricher interface {
	// EnrichContext adds provider-specific data to the context
	EnrichContext(ctx context.Context) context.Context
}

// GoroutineTrace is an optional interface for traces that each goroutine
// recording into them must hold a reference of its own to (see
// NewGoroutineContext). New Relic's are such traces: a transaction reference
// keeps a stack of its open spans and drops a span that ends out of order on
// it, so goroutines that share one reference lose one another's spans.
type GoroutineTrace interface {
	// NewGoroutine returns a reference to the same trace for one new
	// goroutine to record into.
	NewGoroutine() Trace
}

// NewGoroutineContext returns the context one new goroutine is to use in
// place of ctx: the same trace, as a reference of the goroutine's own when the
// trace needs one (see GoroutineTrace). Call it once for each goroutine
// started with a context that may carry a trace, such as each goroutine of an
// errgroup fanning out a request's reads, and use only the returned context
// in that goroutine. It may be called before the goroutine starts or inside
// it. ctx is returned unchanged when it carries no such trace.
//
// A goroutine's spans have the trace's root as their parent, not a span that
// was open where the goroutine was started.
func NewGoroutineContext(ctx context.Context) context.Context {
	trace, ok := TraceFromContext(ctx).(GoroutineTrace)
	if !ok {
		return ctx
	}
	return NewContext(ctx, trace.NewGoroutine())
}

// TraceMethodCall traces a method call with a given struct/package and method names
func TraceMethodCall(ctx context.Context, structOrPackageName, methodName string) *MethodTracer {
	trace := TraceFromContext(ctx)
	if trace == nil {
		return nil
	}

	span := trace.StartSpan(fmt.Sprintf("%s %s", structOrPackageName, methodName))

	return &MethodTracer{
		trace: trace,
		span:  span,
	}
}

// MethodTracer collects analytics for a given method call within an existing
// trace.
type MethodTracer struct {
	trace Trace
	span  Span
}

// AddAttribute adds a key-value pair metadata to the method trace
func (t *MethodTracer) AddAttribute(key string, value interface{}) {
	if t == nil {
		return
	}

	t.span.AddAttribute(key, value)
}

// AddAttributes adds a set of key-value pair metadata to the method trace
func (t *MethodTracer) AddAttributes(attributes map[string]interface{}) {
	if t == nil {
		return
	}

	for key, value := range attributes {
		t.span.AddAttribute(key, value)
	}
}

// OnError observes an error within a method trace
func (t *MethodTracer) OnError(err error) {
	if t == nil {
		return
	}

	if err == nil {
		return
	}

	t.trace.OnError(err)
}

// End completes the trace for the method call.
func (t *MethodTracer) End() {
	if t == nil {
		return
	}

	t.span.End()
}

// traceContextKey is the context key for storing the current trace
type traceContextKey struct{}

// TraceKey is the context key for Trace
var TraceKey = traceContextKey{}

// NewContext returns a new context with the trace attached.
// If the trace implements ContextEnricher, it also enriches the context
// with provider-specific data for automatic instrumentation libraries.
func NewContext(ctx context.Context, trace Trace) context.Context {
	ctx = context.WithValue(ctx, TraceKey, trace)
	if enricher, ok := trace.(ContextEnricher); ok {
		ctx = enricher.EnrichContext(ctx)
	}
	return ctx
}

// TraceFromContext retrieves the trace from context, if present
func TraceFromContext(ctx context.Context) Trace {
	trace, _ := ctx.Value(TraceKey).(Trace)
	return trace
}
