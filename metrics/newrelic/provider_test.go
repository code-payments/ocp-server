package newrelic

import (
	"bytes"
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/newrelic/go-agent/v3/newrelic"
	"github.com/stretchr/testify/require"

	"github.com/code-payments/ocp-server/metrics"
	"github.com/code-payments/ocp-server/metrics/noop"
)

// segmentOrderError begins what the agent logs when it drops a span that
// ended out of order on its reference's stack.
const segmentOrderError = "improper segment use"

// lockedBuffer is the agent's log sink.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newTestTrace(t *testing.T) (metrics.Trace, *lockedBuffer) {
	t.Helper()
	log := &lockedBuffer{}
	app, err := newrelic.NewApplication(
		newrelic.ConfigAppName("metrics-test"),
		newrelic.ConfigLicense(strings.Repeat("0", 40)),
		newrelic.ConfigEnabled(false),
		func(cfg *newrelic.Config) { cfg.Logger = newrelic.NewLogger(log) },
	)
	require.NoError(t, err)
	trace := NewProvider(app).StartTrace("request")
	t.Cleanup(trace.End)
	return trace, log
}

// Two goroutines' spans overlap, and the one started first ends first, as the
// reads of an errgroup fan-out do. Each goroutine records a span through the
// metrics trace (TraceMethodCall) and one through the transaction New Relic's
// integrations read from the context (nrawssdk, nrpgx5).
func TestNewGoroutineContext(t *testing.T) {
	for _, tc := range []struct {
		name         string
		perGoroutine bool
		dropped      bool
	}{
		{"shared reference", false, true},
		{"reference per goroutine", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trace, log := newTestTrace(t)
			ctx := metrics.NewContext(context.Background(), trace)
			goroutineCtx := func() context.Context {
				if tc.perGoroutine {
					return metrics.NewGoroutineContext(ctx)
				}
				return ctx
			}
			a, b := goroutineCtx(), goroutineCtx()

			methodA := metrics.TraceMethodCall(a, "test", "a")
			methodB := metrics.TraceMethodCall(b, "test", "b")
			methodA.End()
			methodB.End()

			datastoreA := newrelic.DatastoreSegment{
				Product:   newrelic.DatastorePostgres,
				Operation: "a",
				StartTime: newrelic.FromContext(a).StartSegmentNow(),
			}
			datastoreB := newrelic.DatastoreSegment{
				Product:   newrelic.DatastorePostgres,
				Operation: "b",
				StartTime: newrelic.FromContext(b).StartSegmentNow(),
			}
			datastoreA.End()
			datastoreB.End()

			require.Equal(t, tc.dropped, strings.Contains(log.String(), segmentOrderError), log.String())
		})
	}
}

func TestNewGoroutineContext_WithoutGoroutineTrace(t *testing.T) {
	ctx := context.Background()
	require.Equal(t, ctx, metrics.NewGoroutineContext(ctx))

	ctx = metrics.NewContext(context.Background(), noop.NewProvider().StartTrace("request"))
	require.Equal(t, ctx, metrics.NewGoroutineContext(ctx))
}
