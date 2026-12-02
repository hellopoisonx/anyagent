package logs

import (
	"bytes"
	"context"
	"io"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/global"
	lognoop "go.opentelemetry.io/otel/log/noop"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

type memLogExporter struct {
	mu      sync.Mutex
	records []sdklog.Record
}

func (e *memLogExporter) Export(_ context.Context, records []sdklog.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, r := range records {
		e.records = append(e.records, r.Clone())
	}
	return nil
}

func (e *memLogExporter) Shutdown(context.Context) error   { return nil }
func (e *memLogExporter) ForceFlush(context.Context) error { return nil }

func (e *memLogExporter) snapshot() []sdklog.Record {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]sdklog.Record, len(e.records))
	copy(out, e.records)
	return out
}

func TestZapAndPayloadExportToOTelWithTraceCorrelation(t *testing.T) {
	var stderr bytes.Buffer
	Init(WithOutput(&stderr), WithLevel(zapcore.DebugLevel), WithJSON())
	t.Cleanup(func() {
		Init(WithOutput(io.Discard))
		global.SetLoggerProvider(lognoop.NewLoggerProvider())
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
	})

	spanExp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(spanExp))
	otel.SetTracerProvider(tp)
	defer func() { _ = tp.Shutdown(context.Background()) }()

	logExp := &memLogExporter{}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(logExp)))
	global.SetLoggerProvider(lp)
	defer func() { _ = lp.Shutdown(context.Background()) }()

	ctx, span := otel.Tracer("test").Start(context.Background(), "op")
	ctx = WithContextAttrs(ctx, otellog.String("anyagent.tenant_id", "t-1"))

	Info("hello zap", TraceField(ctx), zap.String("k", "v"), zap.Int("n", 7), zap.String("apiKey", "sk-otel-secret"), zap.String("authorization", "Bearer otel-tok"))
	EmitPayload(ctx, otellog.SeverityInfo, "anyagent.context.raw", []byte(`{"ok":true}`),
		otellog.String("anyagent.log_kind", "raw_context"),
		otellog.String("anyagent.tenant_id", "t-1"),
	)
	span.End()

	// Context field must not leak into JSON stderr, and EmitPayload must not write to stderr.
	stderrText := stderr.String()
	if strings.Contains(stderrText, "_otel_ctx") {
		t.Fatalf("unexpected context marker in stderr: %s", stderrText)
	}
	if strings.Contains(stderrText, `{"ok":true}`) {
		t.Fatalf("EmitPayload should not write raw payload to stderr: %s", stderrText)
	}

	recs := logExp.snapshot()
	if len(recs) != 2 {
		t.Fatalf("expected 2 OTel log records, got %d", len(recs))
	}

	// Verify zap bridged record.
	r0 := recs[0]
	if r0.Body().AsString() != "hello zap" {
		t.Fatalf("record[0] body = %q, want hello zap", r0.Body().AsString())
	}
	if r0.TraceID() != span.SpanContext().TraceID() {
		t.Fatalf("record[0] traceID = %s, want %s", r0.TraceID(), span.SpanContext().TraceID())
	}
	attrs0 := recordAttrs(r0)
	if attrs0["anyagent.tenant_id"] != "t-1" || attrs0["k"] != "v" || attrs0["n"] != "7" {
		t.Fatalf("unexpected record[0] attrs: %v", attrs0)
	}
	if attrs0["apiKey"] != "[REDACTED]" || attrs0["authorization"] != "[REDACTED]" {
		t.Fatalf("expected OTel record to redact secrets, got %v", attrs0)
	}

	// Verify EmitPayload record with deduped attrs.
	r1 := recs[1]
	if r1.EventName() != "anyagent.context.raw" {
		t.Fatalf("record[1] eventName = %q, want anyagent.context.raw", r1.EventName())
	}
	if r1.Body().AsString() != `{"ok":true}` {
		t.Fatalf("record[1] body = %q, want {\"ok\":true}", r1.Body().AsString())
	}
	if r1.TraceID() != span.SpanContext().TraceID() {
		t.Fatalf("record[1] traceID = %s, want %s", r1.TraceID(), span.SpanContext().TraceID())
	}
	tenantCount := 0
	r1.WalkAttributes(func(kv otellog.KeyValue) bool {
		if kv.Key == "anyagent.tenant_id" {
			tenantCount++
		}
		return true
	})
	if tenantCount != 1 {
		t.Fatalf("expected deduplicated anyagent.tenant_id count=1, got %d", tenantCount)
	}
}

type testArrayMarshaler []string

func (a testArrayMarshaler) MarshalLogArray(enc zapcore.ArrayEncoder) error {
	for _, s := range a {
		enc.AppendString(s)
	}
	return nil
}

type testObjectMarshaler struct {
	Name string
	N    int
}

func (o testObjectMarshaler) MarshalLogObject(enc zapcore.ObjectEncoder) error {
	enc.AddString("name", o.Name)
	enc.AddInt("n", o.N)
	return nil
}

func TestOTelZapFieldEncoderAllTypes(t *testing.T) {
	Init(WithOutput(io.Discard), WithLevel(zapcore.DebugLevel), WithJSON())
	t.Cleanup(func() {
		Init(WithOutput(io.Discard))
		global.SetLoggerProvider(lognoop.NewLoggerProvider())
	})

	logExp := &memLogExporter{}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(logExp)))
	global.SetLoggerProvider(lp)
	defer func() { _ = lp.Shutdown(context.Background()) }()

	ts := time.Date(2026, 12, 1, 10, 20, 30, 123456789, time.UTC)
	bigUint := uint64(math.MaxInt64) + 7
	hugeStr := strings.Repeat("x", maxOTelAttrBytes+32)

	L().With(zap.String("bound", "yes")).Info("all types",
		zap.Bool("b", true),
		zap.Binary("bin", []byte("raw-bin")),
		zap.ByteString("bs", []byte("byte-str")),
		zap.Complex128("c128", complex(1, 2)),
		zap.Complex64("c64", complex(float32(3), float32(4))),
		zap.Duration("dur", 250*time.Millisecond),
		zap.Float64("f64", 1.5),
		zap.Float32("f32", 2.25),
		zap.Int("i", -1),
		zap.Int64("i64", -64),
		zap.Int32("i32", -32),
		zap.Int16("i16", -16),
		zap.Int8("i8", -8),
		zap.Uint("u", 42),
		zap.Uint("u_big", uint(bigUint)),
		zap.Uint64("u64", 64),
		zap.Uint64("u64_big", bigUint),
		zap.Uint32("u32", 32),
		zap.Uint16("u16", 16),
		zap.Uint8("u8", 8),
		zap.Uintptr("ptr", uintptr(0x2a)),
		zap.Time("ts", ts),
		zap.Array("arr", testArrayMarshaler{"a", "b"}),
		zap.Object("obj", testObjectMarshaler{Name: "demo", N: 3}),
		zap.Reflect("nil_ref", nil),
		zap.Reflect("map_ref", map[string]int{"k": 9}),
		zap.Reflect("bad_json", make(chan int)),
		zap.String("huge", hugeStr),
		zap.Namespace("ns"),
	)

	recs := logExp.snapshot()
	if len(recs) != 1 {
		t.Fatalf("expected 1 record, got %d", len(recs))
	}
	attrs := recordAttrs(recs[0])
	checks := map[string]string{
		"bound":   "yes",
		"b":       "true",
		"bin":     "raw-bin",
		"bs":      "byte-str",
		"c128":    "(1+2i)",
		"c64":     "(3+4i)",
		"dur":     "250000000",
		"f64":     "1.5",
		"f32":     "2.25",
		"i":       "-1",
		"i64":     "-64",
		"i32":     "-32",
		"i16":     "-16",
		"i8":      "-8",
		"u":       "42",
		"u64":     "64",
		"u64_big": "9223372036854775814",
		"u32":     "32",
		"u16":     "16",
		"u8":      "8",
		"ptr":     "0x2a",
		"ts":      "2026-12-01T10:20:30.123456789Z",
		"arr":     `["a","b"]`,
		"obj":     `{"n":3,"name":"demo"}`,
		"nil_ref": "null",
		"map_ref": `{"k":9}`,
	}
	for k, want := range checks {
		if got := attrs[k]; got != want {
			t.Errorf("attr[%q] = %q, want %q", k, got, want)
		}
	}
	if !strings.HasSuffix(attrs["huge"], "...[truncated]") {
		t.Errorf("expected huge string attr to be truncated, got len=%d", len(attrs["huge"]))
	}
	if attrs["bad_json"] == "" {
		t.Errorf("expected fallback string for unmarshalable reflected value")
	}
}

func recordAttrs(r sdklog.Record) map[string]string {
	out := make(map[string]string)
	r.WalkAttributes(func(kv otellog.KeyValue) bool {
		out[kv.Key] = kv.Value.String()
		return true
	})
	return out
}
