package logs

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestLocalLogsInjectTraceIDsAndRedactSecrets(t *testing.T) {
	var buf bytes.Buffer
	Init(WithOutput(&buf), WithLevel(zapcore.DebugLevel), WithJSON())
	t.Cleanup(func() {
		Init(WithOutput(io.Discard))
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
	})

	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(tracetest.NewInMemoryExporter()))
	otel.SetTracerProvider(tp)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	ctx, span := otel.Tracer("logs-test").Start(context.Background(), "op")
	Info("auth check",
		TraceField(ctx),
		zap.String("apiKey", "sk-secret-key-123"),
		zap.String("authorization", "Bearer top-secret"),
		zap.String("tenant", "t-prod"),
	)
	span.End()

	raw := strings.TrimSpace(buf.String())
	if strings.Contains(raw, "sk-secret-key-123") || strings.Contains(raw, "top-secret") {
		t.Fatalf("secret leaked into local log output: %s", raw)
	}

	var entry map[string]any
	if err := json.Unmarshal([]byte(raw), &entry); err != nil {
		t.Fatalf("decode JSON log line: %v (%s)", err, raw)
	}
	if entry["trace_id"] != span.SpanContext().TraceID().String() {
		t.Fatalf("trace_id = %v, want %s", entry["trace_id"], span.SpanContext().TraceID())
	}
	if entry["span_id"] != span.SpanContext().SpanID().String() {
		t.Fatalf("span_id = %v, want %s", entry["span_id"], span.SpanContext().SpanID())
	}
	if entry["apiKey"] != "[REDACTED]" || entry["authorization"] != "[REDACTED]" {
		t.Fatalf("expected redacted credentials, got %v", entry)
	}
}

func TestInitHonorsEnvironmentLevelAndFormat(t *testing.T) {
	t.Setenv("ANYAGENT_LOG_LEVEL", "warn")
	t.Setenv("ANYAGENT_LOG_FORMAT", "json")

	var buf bytes.Buffer
	Init(WithOutput(&buf))
	t.Cleanup(func() { Init(WithOutput(io.Discard)) })

	Info("suppressed info")
	Warn("emitted warn", zap.String("component", "test"))

	out := strings.TrimSpace(buf.String())
	if strings.Contains(out, "suppressed info") {
		t.Fatalf("expected info log to be filtered at warn level, got: %s", out)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("expected JSON log line from ANYAGENT_LOG_FORMAT=json, got err=%v out=%q", err, out)
	}
	if parsed["msg"] != "emitted warn" {
		t.Fatalf("msg = %v, want emitted warn", parsed["msg"])
	}
}
