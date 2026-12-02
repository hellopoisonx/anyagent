package bus

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"anyagent/pkg/telemetry/otelinit"
)

func TestW3CTraceContextPropagationAcrossLocalAndGRPCBus(t *testing.T) {
	spanExp := tracetest.NewInMemoryExporter()
	shutdown, enabled, err := otelinit.Init(context.Background(), otelinit.Config{
		ServiceName:   "bus-trace-test",
		TraceExporter: spanExp,
	})
	if err != nil || !enabled {
		t.Fatalf("otelinit.Init: enabled=%v err=%v", enabled, err)
	}
	t.Cleanup(func() {
		_ = shutdown(context.Background())
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
	})

	mgr := NewManager()
	defer mgr.Close()
	target := startTestGRPCBus(t, "127.0.0.1:0", mgr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	clientBus, err := DialTenant(ctx, target, "t-trace")
	if err != nil {
		t.Fatalf("DialTenant: %v", err)
	}
	defer clientBus.Close()

	hostSpanDone := make(chan string, 1)
	unsubHost, err := Subscribe[textPayload](ctx, mgr.Bus("t-trace"), "client.to.host", func(hCtx context.Context, e Event[textPayload]) error {
		_, sp := otel.Tracer("test").Start(hCtx, "host.handler")
		sp.End()
		hostSpanDone <- e.CorrelationID
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe host: %v", err)
	}
	defer unsubHost()

	streamSpanDone := make(chan string, 1)
	unsubClient, err := Subscribe[textPayload](ctx, clientBus, "host.to.client", func(hCtx context.Context, e Event[textPayload]) error {
		_, sp := otel.Tracer("test").Start(hCtx, "client.stream.handler")
		sp.End()
		streamSpanDone <- e.CorrelationID
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe client: %v", err)
	}
	defer unsubClient()

	rootCtx, rootSpan := otel.Tracer("test").Start(WithCorrelationID(ctx, "corr-trace-42"), "root.op")
	if _, err := Publish(rootCtx, clientBus, "client.to.host", "a1", textPayload{Text: "up"}); err != nil {
		t.Fatalf("Publish client->host: %v", err)
	}
	if _, err := Publish(rootCtx, mgr.Bus("t-trace"), "host.to.client", "a1", textPayload{Text: "down"}); err != nil {
		t.Fatalf("Publish host->client: %v", err)
	}
	rootSpan.End()

	if got := recvEvent(t, hostSpanDone, 2*time.Second); got != "corr-trace-42" {
		t.Fatalf("host handler CorrelationID = %q, want corr-trace-42", got)
	}
	if got := recvEvent(t, streamSpanDone, 2*time.Second); got != "corr-trace-42" {
		t.Fatalf("client stream handler CorrelationID = %q, want corr-trace-42", got)
	}

	spans := spanExp.GetSpans()
	byName := make(map[string]tracetest.SpanStub, len(spans))
	for _, sp := range spans {
		byName[sp.Name] = sp
	}
	for _, want := range []string{"host.handler", "client.stream.handler"} {
		sp, ok := byName[want]
		if !ok {
			t.Fatalf("missing span %q", want)
		}
		if sp.SpanContext.TraceID() != rootSpan.SpanContext().TraceID() {
			t.Fatalf("span %q TraceID = %s, want %s", want, sp.SpanContext.TraceID(), rootSpan.SpanContext().TraceID())
		}
		if sp.Parent.SpanID() != rootSpan.SpanContext().SpanID() {
			t.Fatalf("span %q Parent = %s, want %s", want, sp.Parent.SpanID(), rootSpan.SpanContext().SpanID())
		}
	}
}

func TestManagerCloseBlocksSubsequentTenantPublish(t *testing.T) {
	mgr := NewManager()
	if mgr.Closed() {
		t.Fatal("new manager reported Closed=true")
	}
	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !mgr.Closed() {
		t.Fatal("closed manager reported Closed=false")
	}
	if _, err := Publish(context.Background(), mgr.Bus("late-tenant"), "x.y", "a1", textPayload{Text: "z"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Publish after Manager.Close: err = %v, want ErrClosed", err)
	}
}

func initTestMetrics(t *testing.T) *sdkmetric.ManualReader {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	shutdown, enabled, err := otelinit.Init(context.Background(), otelinit.Config{
		ServiceName:  "bus-metrics-test",
		MetricReader: reader,
	})
	if err != nil || !enabled {
		t.Fatalf("otelinit.Init: enabled=%v err=%v", enabled, err)
	}
	t.Cleanup(func() {
		_ = shutdown(context.Background())
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
	})
	return reader
}

func collectInt64SumByStatus(t *testing.T, reader *sdkmetric.ManualReader, metricName string) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	got := make(map[string]int64)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != metricName {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				t.Fatalf("metric %s data type = %T, want Sum[int64]", metricName, m.Data)
			}
			for _, dp := range sum.DataPoints {
				st, ok := dp.Attributes.Value(attribute.Key("status"))
				key := ""
				if ok {
					key = st.AsString()
				}
				got[key] += dp.Value
			}
		}
	}
	return got
}

func TestDispatcherPublishCancelCloseAndHandlerMetrics(t *testing.T) {
	reader := initTestMetrics(t)

	mgr := NewManager()
	defer mgr.Close()
	b := mgr.Bus("t-dispatch")

	block := make(chan struct{})
	entered := make(chan struct{})
	if _, err := Subscribe[textPayload](context.Background(), b, "work.block", func(_ context.Context, e Event[textPayload]) error {
		if e.Payload.Text == "first" {
			close(entered)
			<-block
		}
		return nil
	}); err != nil {
		t.Fatalf("Subscribe block: %v", err)
	}
	if _, err := Subscribe[textPayload](context.Background(), b, "work.err", func(_ context.Context, _ Event[textPayload]) error {
		return errors.New("boom-err")
	}); err != nil {
		t.Fatalf("Subscribe err: %v", err)
	}
	if _, err := Subscribe[textPayload](context.Background(), b, "work.panic", func(_ context.Context, _ Event[textPayload]) error {
		panic("boom-panic")
	}); err != nil {
		t.Fatalf("Subscribe panic: %v", err)
	}

	// Block agent a1's worker and fill its channel buffer so a canceled Publish fails cleanly.
	if _, err := Publish(context.Background(), b, "work.block", "a1", textPayload{Text: "first"}); err != nil {
		t.Fatalf("Publish first: %v", err)
	}
	<-entered
	for range queueCapacity {
		if _, err := Publish(context.Background(), b, "work.block", "a1", textPayload{Text: "fill"}); err != nil {
			t.Fatalf("Publish fill: %v", err)
		}
	}
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Publish(canceledCtx, b, "work.block", "a1", textPayload{Text: "overflow"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("overflow Publish err = %v, want context.Canceled", err)
	}
	close(block)

	if _, err := Publish(context.Background(), b, "work.err", "a2", textPayload{Text: "e"}); err != nil {
		t.Fatalf("Publish err: %v", err)
	}
	if _, err := Publish(context.Background(), b, "work.panic", "a2", textPayload{Text: "p"}); err != nil {
		t.Fatalf("Publish panic: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := Publish(context.Background(), b, "work.after", "a2", textPayload{Text: "c"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Publish after close err = %v, want ErrClosed", err)
	}

	pubCounts := collectInt64SumByStatus(t, reader, "anyagent.bus.events.published")
	if pubCounts["canceled"] != 1 {
		t.Errorf("published canceled = %d, want 1 (all=%v)", pubCounts["canceled"], pubCounts)
	}
	if pubCounts["closed"] != 1 {
		t.Errorf("published closed = %d, want 1 (all=%v)", pubCounts["closed"], pubCounts)
	}
	if pubCounts["ok"] != int64(queueCapacity+3) {
		t.Errorf("published ok = %d, want %d", pubCounts["ok"], queueCapacity+3)
	}

	handlerCounts := collectInt64SumByStatus(t, reader, "anyagent.bus.handler.calls")
	if handlerCounts["error"] != 1 || handlerCounts["panic"] != 1 {
		t.Errorf("handler counts = %v, want error=1 panic=1", handlerCounts)
	}
	depthCounts := collectInt64SumByStatus(t, reader, "anyagent.bus.queue.depth")
	if depthCounts[""] != 0 {
		t.Errorf("queue depth after Close drain = %d, want 0", depthCounts[""])
	}
}
