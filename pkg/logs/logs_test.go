package logs

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"

	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/global"
	lognoop "go.opentelemetry.io/otel/log/noop"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestLazyDefaultLoggerDoesNotReadEnv(t *testing.T) {
	prev := logger.Swap(nil)
	t.Cleanup(func() { logger.Store(prev) })

	// Set env vars that Init would honor; lazy L() must ignore them and
	// install a plain Info-level console logger without panicking or nil.
	t.Setenv("ANYAGENT_LOG_LEVEL", "error")
	t.Setenv("ANYAGENT_LOG_FORMAT", "json")

	l := L()
	if l == nil {
		t.Fatal("L() returned nil")
	}
	if !l.Core().Enabled(zapcore.InfoLevel) {
		t.Error("lazy default logger should enable InfoLevel regardless of ANYAGENT_LOG_LEVEL")
	}
	if l.Core().Enabled(zapcore.DebugLevel) {
		t.Error("lazy default logger should not enable DebugLevel")
	}
	if L() != l {
		t.Error("subsequent L() call did not return cached default logger")
	}
}

func TestInitLevelFormatAndOptionOverrides(t *testing.T) {
	t.Cleanup(func() { Init(WithOutput(io.Discard)) })

	levelCases := []struct {
		env  string
		want zapcore.Level
	}{
		{"debug", zapcore.DebugLevel},
		{" DEBUG ", zapcore.DebugLevel},
		{"warn", zapcore.WarnLevel},
		{"warning", zapcore.WarnLevel},
		{"error", zapcore.ErrorLevel},
		{"info", zapcore.InfoLevel},
		{"unknown", zapcore.InfoLevel},
		{"", zapcore.InfoLevel},
	}
	for _, tc := range levelCases {
		t.Run("level_"+tc.env, func(t *testing.T) {
			t.Setenv("ANYAGENT_LOG_LEVEL", tc.env)
			t.Setenv("ANYAGENT_LOG_FORMAT", "")
			var buf bytes.Buffer
			l := Init(WithOutput(&buf))
			if !l.Core().Enabled(tc.want) {
				t.Errorf("env %q: expected level %v enabled", tc.env, tc.want)
			}
			if tc.want > zapcore.DebugLevel && l.Core().Enabled(tc.want-1) {
				t.Errorf("env %q: expected level %v disabled", tc.env, tc.want-1)
			}
		})
	}

	// Explicit options override environment defaults.
	t.Setenv("ANYAGENT_LOG_LEVEL", "error")
	t.Setenv("ANYAGENT_LOG_FORMAT", "console")
	var buf bytes.Buffer
	Init(WithOutput(&buf), WithLevel(zapcore.DebugLevel), WithJSON())

	Debug("dbg line", zap.String("k", "v"))
	With(zap.String("scoped", "yes")).Info("with line")
	FromContext(nil).Warn("nil ctx warn")
	Error("err line")

	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("got %d JSON lines, want 4:\n%s", len(lines), buf.String())
	}
	var first map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatalf("expected JSON line: %v (%s)", err, lines[0])
	}
	if first["msg"] != "dbg line" || first["k"] != "v" {
		t.Errorf("unexpected first entry: %v", first)
	}
	var second map[string]any
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatalf("expected JSON line: %v (%s)", err, lines[1])
	}
	if second["scoped"] != "yes" {
		t.Errorf("With field missing: %v", second)
	}
}

func TestEmitPayloadGatingAndTruncation(t *testing.T) {
	t.Cleanup(func() {
		global.SetLoggerProvider(lognoop.NewLoggerProvider())
	})

	// Under the noop provider, OTelEnabled is false and EmitPayload is a no-op.
	global.SetLoggerProvider(lognoop.NewLoggerProvider())
	if OTelEnabled(context.Background(), otellog.SeverityInfo) {
		t.Fatal("OTelEnabled = true under noop provider, want false")
	}
	if OTelEnabled(nil, otellog.SeverityInfo) {
		t.Fatal("OTelEnabled(nil) = true under noop provider, want false")
	}
	EmitPayload(nil, otellog.SeverityInfo, "noop.event", []byte("ignored"))

	// Under an active SDK LoggerProvider, OTelEnabled is true and payloads are
	// exported with truncation metadata when exceeding maxOTelBodyBytes.
	exp := &memLogExporter{}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(exp)))
	global.SetLoggerProvider(lp)
	defer func() { _ = lp.Shutdown(context.Background()) }()

	if !OTelEnabled(context.Background(), otellog.SeverityInfo) {
		t.Fatal("OTelEnabled = false under SDK provider, want true")
	}

	ctx := WithContextAttrs(context.Background(), otellog.String("tenant", "t1"))
	small := []byte(`{"a":1}`)
	EmitPayload(ctx, otellog.SeverityInfo, "test.small", small)

	huge := bytes.Repeat([]byte("x"), maxOTelBodyBytes+1024)
	EmitPayload(ctx, otellog.SeverityWarn, "test.huge", huge, otellog.String("tenant", "t2"))

	recs := exp.snapshot()
	if len(recs) != 2 {
		t.Fatalf("exported %d records, want 2", len(recs))
	}

	a0 := recordAttrs(recs[0])
	if a0["payload.truncated"] != "false" || a0["tenant"] != "t1" {
		t.Errorf("record[0] attrs = %v", a0)
	}
	if recs[0].Body().AsString() != string(small) {
		t.Errorf("record[0] body = %q, want %q", recs[0].Body().AsString(), small)
	}

	a1 := recordAttrs(recs[1])
	if a1["payload.truncated"] != "true" || a1["tenant"] != "t2" {
		t.Errorf("record[1] attrs = %v, want truncated=true and deduped tenant=t2", a1)
	}
	if len(recs[1].Body().AsString()) != maxOTelBodyBytes {
		t.Errorf("record[1] body len = %d, want %d", len(recs[1].Body().AsString()), maxOTelBodyBytes)
	}
}
