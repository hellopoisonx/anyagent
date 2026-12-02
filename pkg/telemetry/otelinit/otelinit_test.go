package otelinit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/global"
	lognoop "go.opentelemetry.io/otel/log/noop"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"anyagent/pkg/telemetry"
)

func resetGlobals(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetMeterProvider(noop.NewMeterProvider())
		global.SetLoggerProvider(lognoop.NewLoggerProvider())
	})
}

func TestInitDisabledWithoutEndpoint(t *testing.T) {
	resetGlobals(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", "")
	t.Setenv("OTEL_SDK_DISABLED", "")
	shutdown, enabled, err := Init(context.Background(), Config{ServiceName: "test-svc"})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if enabled {
		t.Fatal("expected enabled=false when no OTLP endpoint is configured")
	}
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}

func TestInitRespectsSDKDisabled(t *testing.T) {
	resetGlobals(t)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4318")
	t.Setenv("OTEL_SDK_DISABLED", "true")

	shutdown, enabled, err := Init(context.Background(), Config{ServiceName: "test-svc"})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if enabled {
		t.Fatal("expected enabled=false when OTEL_SDK_DISABLED=true")
	}
	_ = shutdown(context.Background())
}

func TestInitExportsTracesAndMetricsViaOTLPHTTP(t *testing.T) {
	resetGlobals(t)
	var traceHits, metricHits, logHits atomic.Int32
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/traces":
			traceHits.Add(1)
		case "/v1/metrics":
			metricHits.Add(1)
		case "/v1/logs":
			logHits.Add(1)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", collector.URL)
	t.Setenv("OTEL_SDK_DISABLED", "")

	ctx := context.Background()
	shutdown, enabled, err := Init(ctx, Config{
		ServiceName:    "anyagent-test",
		MetricInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if !enabled {
		t.Fatal("expected enabled=true with OTLP endpoint")
	}

	_, span := otel.Tracer("test").Start(ctx, "test.op")
	span.End()
	ctr, err := otel.Meter("test").Int64Counter("test.counter")
	if err != nil {
		t.Fatalf("counter: %v", err)
	}
	ctr.Add(ctx, 1)
	var rec otellog.Record
	rec.SetBody(otellog.StringValue("hello otel log"))
	rec.SetSeverity(otellog.SeverityInfo)
	global.Logger("test").Emit(ctx, rec)

	if err := shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if traceHits.Load() == 0 {
		t.Fatal("expected at least one OTLP /v1/traces export")
	}
	if metricHits.Load() == 0 {
		t.Fatal("expected at least one OTLP /v1/metrics export")
	}
	if logHits.Load() == 0 {
		t.Fatal("expected at least one OTLP /v1/logs export")
	}
}

func TestInitSpanPropagationRoundTrip(t *testing.T) {
	resetGlobals(t)
	spanExp := tracetest.NewInMemoryExporter()
	metricReader := sdkmetric.NewManualReader()
	shutdown, enabled, err := Init(context.Background(), Config{
		ServiceName:   "anyagent-test",
		TraceExporter: spanExp,
		MetricReader:  metricReader,
	})
	if err != nil || !enabled {
		t.Fatalf("Init: enabled=%v err=%v", enabled, err)
	}
	defer func() { _ = shutdown(context.Background()) }()

	parentCtx, parentSpan := otel.Tracer("test").Start(context.Background(), "parent")
	carrier := telemetry.InjectMap(parentCtx)
	parentSpan.End()
	if carrier["traceparent"] == "" {
		t.Fatalf("expected traceparent in carrier, got %v", carrier)
	}

	childCtx := telemetry.ExtractMap(context.Background(), carrier)
	_, childSpan := otel.Tracer("test").Start(childCtx, "child")
	childSpan.End()

	spans := spanExp.GetSpans()
	if len(spans) != 2 {
		t.Fatalf("expected 2 spans, got %d", len(spans))
	}
	if spans[0].SpanContext.TraceID() != spans[1].SpanContext.TraceID() {
		t.Fatalf("trace ID mismatch: %s vs %s", spans[0].SpanContext.TraceID(), spans[1].SpanContext.TraceID())
	}
	if spans[1].Parent.SpanID() != spans[0].SpanContext.SpanID() {
		t.Fatalf("expected child parent %s, got %s", spans[0].SpanContext.SpanID(), spans[1].Parent.SpanID())
	}
	var rm metricdata.ResourceMetrics
	if err := metricReader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	var _ *sdktrace.TracerProvider
}
