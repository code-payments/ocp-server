package metrics

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	grpc_core "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/code-payments/ocp-server/metrics"
)

const testFullMethod = "/test.v1.Test/Method"

func TestStreamServerInterceptor_ServerStreamTraceStartsAfterRequest(t *testing.T) {
	log := &eventLog{}
	provider := &fakeProvider{log: log}
	ss := &fakeServerStream{
		ctx: context.Background(),
		log: log,
		recv: func() error {
			time.Sleep(10 * time.Millisecond)
			return nil
		},
	}

	interceptor := StreamServerInterceptor(provider)
	err := interceptor(nil, ss, serverStreamInfo(), func(_ interface{}, stream grpc_core.ServerStream) error {
		assert.Nil(t, metrics.TraceFromContext(stream.Context()))
		assert.NotNil(t, stream.Context().Value(metrics.ProviderContextKey))

		require.NoError(t, stream.RecvMsg(&emptypb.Empty{}))

		trace := metrics.TraceFromContext(stream.Context())
		require.NotNil(t, trace)
		assert.Same(t, provider.only(t), trace)

		return stream.SendMsg(&emptypb.Empty{})
	})
	require.NoError(t, err)

	assert.Equal(t, []string{"recv", "start", "send", "end"}, log.get())

	trace := provider.only(t)
	assert.Equal(t, 1, trace.ended)
	assert.Equal(t, codes.OK.String(), trace.attrs[grpcResponseStatusCodeAttributeKey])
	assert.Equal(t, "Method", trace.attrs[grpcRequestMethodAttributeKey])

	wait, ok := trace.attrs[grpcRequestReceiveWaitAttributeKey].(float64)
	require.True(t, ok)
	assert.GreaterOrEqual(t, wait, float64(10))
}

func TestStreamServerInterceptor_ServerStreamFailedRequest(t *testing.T) {
	log := &eventLog{}
	provider := &fakeProvider{log: log}
	ss := &fakeServerStream{
		ctx: context.Background(),
		log: log,
		recv: func() error {
			return status.Error(codes.Canceled, "")
		},
	}

	interceptor := StreamServerInterceptor(provider)
	err := interceptor(nil, ss, serverStreamInfo(), func(_ interface{}, stream grpc_core.ServerStream) error {
		return stream.RecvMsg(&emptypb.Empty{})
	})
	assert.Equal(t, codes.Canceled, status.Code(err))

	assert.Equal(t, []string{"recv", "start", "end"}, log.get())

	trace := provider.only(t)
	assert.Equal(t, 1, trace.ended)
	assert.Equal(t, codes.Canceled.String(), trace.attrs[grpcResponseStatusCodeAttributeKey])
	assert.Contains(t, trace.attrs, grpcRequestReceiveWaitAttributeKey)
}

func TestStreamServerInterceptor_ServerStreamEndsBeforeRequest(t *testing.T) {
	log := &eventLog{}
	provider := &fakeProvider{log: log}
	ss := &fakeServerStream{ctx: context.Background(), log: log}

	interceptor := StreamServerInterceptor(provider)
	err := interceptor(nil, ss, serverStreamInfo(), func(_ interface{}, _ grpc_core.ServerStream) error {
		return status.Error(codes.FailedPrecondition, "")
	})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))

	assert.Equal(t, []string{"start", "end"}, log.get())

	trace := provider.only(t)
	assert.Equal(t, 1, trace.ended)
	assert.Equal(t, codes.FailedPrecondition.String(), trace.attrs[grpcResponseStatusCodeAttributeKey])
	assert.NotContains(t, trace.attrs, grpcRequestReceiveWaitAttributeKey)
}

func TestStreamServerInterceptor_ServerStreamPanicEndsTrace(t *testing.T) {
	log := &eventLog{}
	provider := &fakeProvider{log: log}
	ss := &fakeServerStream{ctx: context.Background(), log: log}

	interceptor := StreamServerInterceptor(provider)
	assert.Panics(t, func() {
		_ = interceptor(nil, ss, serverStreamInfo(), func(_ interface{}, stream grpc_core.ServerStream) error {
			require.NoError(t, stream.RecvMsg(&emptypb.Empty{}))
			panic("handler")
		})
	})

	assert.Equal(t, []string{"recv", "start", "end"}, log.get())
	assert.Equal(t, 1, provider.only(t).ended)
}

func TestStreamServerInterceptor_ClientStreamTraceStartsAtOpen(t *testing.T) {
	log := &eventLog{}
	provider := &fakeProvider{log: log}
	ss := &fakeServerStream{ctx: context.Background(), log: log}

	info := &grpc_core.StreamServerInfo{
		FullMethod:     testFullMethod,
		IsClientStream: true,
		IsServerStream: true,
	}

	interceptor := StreamServerInterceptor(provider)
	err := interceptor(nil, ss, info, func(_ interface{}, stream grpc_core.ServerStream) error {
		trace := metrics.TraceFromContext(stream.Context())
		require.NotNil(t, trace)

		require.NoError(t, stream.RecvMsg(&emptypb.Empty{}))
		require.NoError(t, stream.RecvMsg(&emptypb.Empty{}))
		assert.Same(t, trace, metrics.TraceFromContext(stream.Context()))

		return nil
	})
	require.NoError(t, err)

	assert.Equal(t, []string{"start", "recv", "recv", "end"}, log.get())

	trace := provider.only(t)
	assert.Equal(t, 1, trace.ended)
	assert.Equal(t, codes.OK.String(), trace.attrs[grpcResponseStatusCodeAttributeKey])
	assert.NotContains(t, trace.attrs, grpcRequestReceiveWaitAttributeKey)
}

func serverStreamInfo() *grpc_core.StreamServerInfo {
	return &grpc_core.StreamServerInfo{
		FullMethod:     testFullMethod,
		IsServerStream: true,
	}
}

type eventLog struct {
	mu     sync.Mutex
	events []string
}

func (l *eventLog) add(event string) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.events = append(l.events, event)
}

func (l *eventLog) get() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]string(nil), l.events...)
}

type fakeProvider struct {
	log *eventLog

	mu     sync.Mutex
	traces []*fakeTrace
}

func (p *fakeProvider) StartTrace(name string) metrics.Trace {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.log.add("start")
	trace := &fakeTrace{name: name, log: p.log, attrs: make(map[string]interface{})}
	p.traces = append(p.traces, trace)
	return trace
}

func (p *fakeProvider) only(t *testing.T) *fakeTrace {
	p.mu.Lock()
	defer p.mu.Unlock()

	require.Len(t, p.traces, 1)
	return p.traces[0]
}

func (p *fakeProvider) RecordEvent(string, map[string]interface{}) {}
func (p *fakeProvider) RecordCount(string, uint64)                 {}
func (p *fakeProvider) RecordDuration(string, time.Duration)       {}

type fakeTrace struct {
	name  string
	log   *eventLog
	attrs map[string]interface{}
	ended int
}

func (t *fakeTrace) StartSpan(string) metrics.Span { return fakeSpan{} }

func (t *fakeTrace) AddAttribute(key string, value interface{}) {
	t.attrs[key] = value
}

func (t *fakeTrace) OnError(error) {}

func (t *fakeTrace) SetRequest(metrics.Request) {}

func (t *fakeTrace) SetResponse(http.ResponseWriter) http.ResponseWriter {
	return fakeResponseWriter{}
}

// fakeResponseWriter accepts the gRPC code the interceptor writes as the
// status, which an httptest.ResponseRecorder rejects for codes.OK (0).
type fakeResponseWriter struct{}

func (fakeResponseWriter) Header() http.Header         { return http.Header{} }
func (fakeResponseWriter) Write(b []byte) (int, error) { return len(b), nil }
func (fakeResponseWriter) WriteHeader(int)             {}

func (t *fakeTrace) End() {
	t.log.add("end")
	t.ended++
}

type fakeSpan struct{}

func (fakeSpan) AddAttribute(string, interface{}) {}
func (fakeSpan) End()                             {}

type fakeServerStream struct {
	grpc_core.ServerStream

	ctx  context.Context
	log  *eventLog
	recv func() error
}

func (s *fakeServerStream) Context() context.Context {
	return s.ctx
}

func (s *fakeServerStream) RecvMsg(interface{}) error {
	var err error
	if s.recv != nil {
		err = s.recv()
	}
	s.log.add("recv")
	return err
}

func (s *fakeServerStream) SendMsg(interface{}) error {
	s.log.add("send")
	return nil
}
