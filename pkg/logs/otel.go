package logs

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"time"

	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/global"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

const (
	otelScopeName = "anyagent"

	// Keep individual OTel log attribute values comfortably under Loki's 64KB
	// max_structured_metadata_size limit so verbose debug fields never cause
	// entire log records to be rejected on ingest.
	maxOTelAttrBytes = 16 * 1024

	// Keep raw payload bodies under Loki's default 256KB max_line_size limit.
	maxOTelBodyBytes = 220 * 1024

	ctxFieldKey = "_otel_ctx"
)

type ctxAttrsKey struct{}

// TraceField returns a zap.Field carrying ctx for OpenTelemetry trace/span and
// attribute correlation. Console and JSON encoders ignore it via SkipType.
func TraceField(ctx context.Context) zap.Field {
	if ctx == nil {
		return zap.Skip()
	}
	return zapcore.Field{
		Key:       ctxFieldKey,
		Type:      zapcore.SkipType,
		Interface: ctx,
	}
}

// FromContext returns the global logger bound to ctx for trace/span and
// context-attribute correlation.
func FromContext(ctx context.Context) *zap.Logger {
	if ctx == nil {
		return L()
	}
	return L().With(TraceField(ctx))
}

// WithContextAttrs returns a child context carrying default OpenTelemetry log
// attributes that are automatically attached to logs emitted with ctx.
func WithContextAttrs(ctx context.Context, attrs ...otellog.KeyValue) context.Context {
	if len(attrs) == 0 {
		return ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}
	prev := contextAttrs(ctx)
	merged := make([]otellog.KeyValue, 0, len(prev)+len(attrs))
	merged = append(merged, prev...)
	merged = append(merged, attrs...)
	return context.WithValue(ctx, ctxAttrsKey{}, merged)
}

func contextAttrs(ctx context.Context) []otellog.KeyValue {
	if ctx == nil {
		return nil
	}
	attrs, _ := ctx.Value(ctxAttrsKey{}).([]otellog.KeyValue)
	return attrs
}

// OTelEnabled reports whether the global OpenTelemetry LoggerProvider will emit
// a record at severity for ctx. Callers can gate expensive payload serialization
// on this check.
func OTelEnabled(ctx context.Context, severity otellog.Severity) bool {
	if ctx == nil {
		ctx = context.Background()
	}
	return global.Logger(otelScopeName).Enabled(ctx, otellog.EnabledParameters{
		Severity: severity,
	})
}

// EmitPayload emits a dedicated OpenTelemetry log record whose body holds raw
// payload data (such as assembled context or raw LLM HTTP request JSON) without
// flooding stderr. Context trace/span IDs and attributes from WithContextAttrs
// are attached automatically.
func EmitPayload(ctx context.Context, severity otellog.Severity, eventName string, body []byte, attrs ...otellog.KeyValue) {
	if ctx == nil {
		ctx = context.Background()
	}
	logger := global.Logger(otelScopeName)
	if !logger.Enabled(ctx, otellog.EnabledParameters{Severity: severity, EventName: eventName}) {
		return
	}
	truncated := false
	text := string(body)
	if len(text) > maxOTelBodyBytes {
		text = text[:maxOTelBodyBytes]
		truncated = true
	}
	now := time.Now()
	var rec otellog.Record
	rec.SetTimestamp(now)
	rec.SetObservedTimestamp(now)
	rec.SetSeverity(severity)
	rec.SetSeverityText(severity.String())
	if eventName != "" {
		rec.SetEventName(eventName)
	}
	rec.SetBody(otellog.StringValue(text))
	allAttrs := make([]otellog.KeyValue, 0, len(contextAttrs(ctx))+len(attrs)+2)
	allAttrs = append(allAttrs, contextAttrs(ctx)...)
	allAttrs = append(allAttrs,
		otellog.Int("payload.bytes", len(body)),
		otellog.Bool("payload.truncated", truncated),
	)
	allAttrs = append(allAttrs, attrs...)
	rec.AddAttributes(dedupeKeyValues(allAttrs)...)
	logger.Emit(ctx, rec)
}

func dedupeKeyValues(in []otellog.KeyValue) []otellog.KeyValue {
	if len(in) <= 1 {
		return in
	}
	out := make([]otellog.KeyValue, 0, len(in))
	idx := make(map[string]int, len(in))
	for _, kv := range in {
		if pos, ok := idx[kv.Key]; ok {
			out[pos] = kv
		} else {
			idx[kv.Key] = len(out)
			out = append(out, kv)
		}
	}
	return out
}

type localCore struct {
	inner zapcore.Core
	ctx   context.Context
}

func newLocalCore(inner zapcore.Core) zapcore.Core {
	return &localCore{inner: inner}
}

func (c *localCore) Enabled(lvl zapcore.Level) bool { return c.inner.Enabled(lvl) }

func (c *localCore) With(fields []zapcore.Field) zapcore.Core {
	ctx, sanitized := sanitizeLocalFields(fields)
	nextCtx := c.ctx
	if ctx != nil {
		nextCtx = ctx
	}
	return &localCore{
		inner: c.inner.With(sanitized),
		ctx:   nextCtx,
	}
}

func (c *localCore) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(ent.Level) {
		return ce.AddCore(ent, c)
	}
	return ce
}

func (c *localCore) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	ctx, out := sanitizeLocalFields(fields)
	if ctx == nil {
		ctx = c.ctx
	}
	if ctx != nil {
		if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
			if !hasFieldKey(out, "trace_id") {
				out = append(out, zap.String("trace_id", sc.TraceID().String()))
			}
			if !hasFieldKey(out, "span_id") {
				out = append(out, zap.String("span_id", sc.SpanID().String()))
			}
		}
	}
	return c.inner.Write(ent, out)
}

func (c *localCore) Sync() error { return c.inner.Sync() }

func hasFieldKey(fields []zapcore.Field, key string) bool {
	for _, f := range fields {
		if f.Key == key {
			return true
		}
	}
	return false
}

func isRedactedLogKey(key string) bool {
	switch key {
	case "api_key", "apiKey", "apikey", "authorization", "Authorization", "password", "secret", "auth_token", "authToken":
		return true
	default:
		return false
	}
}

func sanitizeLocalFields(fields []zapcore.Field) (context.Context, []zapcore.Field) {
	if len(fields) == 0 {
		return nil, nil
	}
	out := make([]zapcore.Field, 0, len(fields)+2)
	var ctx context.Context
	for _, f := range fields {
		if f.Type == zapcore.SkipType {
			if f.Key == ctxFieldKey {
				if c, ok := f.Interface.(context.Context); ok && c != nil {
					ctx = c
				}
			}
			continue
		}
		if isRedactedLogKey(f.Key) {
			out = append(out, zap.String(f.Key, "[REDACTED]"))
			continue
		}
		out = append(out, f)
	}
	return ctx, out
}

// otelCore bridges zap log entries into the global OpenTelemetry LoggerProvider.
// Because global.Logger delegates dynamically, loggers initialized before
// otelinit.Init automatically begin exporting once a provider is installed.
type otelCore struct {
	level zapcore.LevelEnabler
	ctx   context.Context
	attrs []otellog.KeyValue
}

func newOTelCore(level zapcore.LevelEnabler) zapcore.Core {
	return &otelCore{level: level}
}

func (c *otelCore) Enabled(lvl zapcore.Level) bool {
	if !c.level.Enabled(lvl) {
		return false
	}
	ctx := c.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	return global.Logger(otelScopeName).Enabled(ctx, otellog.EnabledParameters{
		Severity: zapToOTelSeverity(lvl),
	})
}

func (c *otelCore) With(fields []zapcore.Field) zapcore.Core {
	ctx, added := encodeZapFields(fields)
	clone := &otelCore{
		level: c.level,
		ctx:   c.ctx,
		attrs: make([]otellog.KeyValue, 0, len(c.attrs)+len(added)),
	}
	if ctx != nil {
		clone.ctx = ctx
	}
	clone.attrs = append(clone.attrs, c.attrs...)
	clone.attrs = append(clone.attrs, added...)
	return clone
}

func (c *otelCore) Check(ent zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if c.Enabled(ent.Level) {
		return ce.AddCore(ent, c)
	}
	return ce
}

func (c *otelCore) Write(ent zapcore.Entry, fields []zapcore.Field) error {
	ctx, added := encodeZapFields(fields)
	if ctx == nil {
		ctx = c.ctx
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var rec otellog.Record
	ts := ent.Time
	if ts.IsZero() {
		ts = time.Now()
	}
	rec.SetTimestamp(ts)
	rec.SetObservedTimestamp(time.Now())
	rec.SetSeverity(zapToOTelSeverity(ent.Level))
	rec.SetSeverityText(ent.Level.CapitalString())
	rec.SetBody(otellog.StringValue(ent.Message))

	if inherited := contextAttrs(ctx); len(inherited) > 0 {
		rec.AddAttributes(inherited...)
	}
	if ent.LoggerName != "" {
		rec.AddAttributes(otellog.String("logger", ent.LoggerName))
	}
	if ent.Caller.Defined {
		rec.AddAttributes(otellog.String("code.filepath", ent.Caller.File), otellog.Int("code.lineno", ent.Caller.Line))
	}
	if ent.Stack != "" {
		rec.AddAttributes(otellog.String("exception.stacktrace", truncateAttr(ent.Stack)))
	}
	if len(c.attrs) > 0 {
		rec.AddAttributes(c.attrs...)
	}
	if len(added) > 0 {
		rec.AddAttributes(added...)
	}
	global.Logger(otelScopeName).Emit(ctx, rec)
	return nil
}

func (c *otelCore) Sync() error { return nil }

func zapToOTelSeverity(lvl zapcore.Level) otellog.Severity {
	switch lvl {
	case zapcore.DebugLevel:
		return otellog.SeverityDebug
	case zapcore.InfoLevel:
		return otellog.SeverityInfo
	case zapcore.WarnLevel:
		return otellog.SeverityWarn
	case zapcore.ErrorLevel:
		return otellog.SeverityError
	case zapcore.DPanicLevel, zapcore.PanicLevel, zapcore.FatalLevel:
		return otellog.SeverityFatal
	default:
		return otellog.SeverityInfo
	}
}

func encodeZapFields(fields []zapcore.Field) (context.Context, []otellog.KeyValue) {
	if len(fields) == 0 {
		return nil, nil
	}
	enc := &otelFieldEncoder{attrs: make([]otellog.KeyValue, 0, len(fields))}
	var ctx context.Context
	for _, f := range fields {
		if f.Type == zapcore.SkipType {
			if f.Key == ctxFieldKey {
				if c, ok := f.Interface.(context.Context); ok && c != nil {
					ctx = c
				}
			}
			continue
		}
		if isRedactedLogKey(f.Key) {
			enc.add(otellog.String(f.Key, "[REDACTED]"))
			continue
		}
		f.AddTo(enc)
	}
	return ctx, enc.attrs
}

func truncateAttr(s string) string {
	if len(s) <= maxOTelAttrBytes {
		return s
	}
	return s[:maxOTelAttrBytes] + "...[truncated]"
}

type otelFieldEncoder struct {
	attrs []otellog.KeyValue
}

func (e *otelFieldEncoder) add(kv otellog.KeyValue) { e.attrs = append(e.attrs, kv) }

func (e *otelFieldEncoder) AddArray(key string, marshaler zapcore.ArrayMarshaler) error {
	m := zapcore.NewMapObjectEncoder()
	if err := m.AddArray(key, marshaler); err != nil {
		return err
	}
	return e.AddReflected(key, m.Fields[key])
}

func (e *otelFieldEncoder) AddObject(key string, marshaler zapcore.ObjectMarshaler) error {
	m := zapcore.NewMapObjectEncoder()
	if err := m.AddObject(key, marshaler); err != nil {
		return err
	}
	return e.AddReflected(key, m.Fields[key])
}

func (e *otelFieldEncoder) AddBinary(key string, value []byte) {
	e.add(otellog.String(key, truncateAttr(string(value))))
}

func (e *otelFieldEncoder) AddByteString(key string, value []byte) {
	e.add(otellog.String(key, truncateAttr(string(value))))
}
func (e *otelFieldEncoder) AddBool(key string, value bool) { e.add(otellog.Bool(key, value)) }
func (e *otelFieldEncoder) AddComplex128(key string, value complex128) {
	e.add(otellog.String(key, fmt.Sprint(value)))
}

func (e *otelFieldEncoder) AddComplex64(key string, value complex64) {
	e.add(otellog.String(key, fmt.Sprint(value)))
}

func (e *otelFieldEncoder) AddDuration(key string, value time.Duration) {
	e.add(otellog.Int64(key, value.Nanoseconds()))
}

func (e *otelFieldEncoder) AddFloat64(key string, value float64) {
	e.add(otellog.Float64(key, value))
}

func (e *otelFieldEncoder) AddFloat32(key string, value float32) {
	e.add(otellog.Float64(key, float64(value)))
}
func (e *otelFieldEncoder) AddInt(key string, value int)     { e.add(otellog.Int(key, value)) }
func (e *otelFieldEncoder) AddInt64(key string, value int64) { e.add(otellog.Int64(key, value)) }
func (e *otelFieldEncoder) AddInt32(key string, value int32) { e.add(otellog.Int64(key, int64(value))) }

func (e *otelFieldEncoder) AddInt16(key string, value int16) { e.add(otellog.Int64(key, int64(value))) }

func (e *otelFieldEncoder) AddInt8(key string, value int8) { e.add(otellog.Int64(key, int64(value))) }

func (e *otelFieldEncoder) AddString(key, value string) {
	e.add(otellog.String(key, truncateAttr(value)))
}

func (e *otelFieldEncoder) AddTime(key string, value time.Time) {
	e.add(otellog.String(key, value.UTC().Format(time.RFC3339Nano)))
}

func (e *otelFieldEncoder) AddUint(key string, value uint) {
	if value > math.MaxInt64 {
		e.add(otellog.String(key, fmt.Sprintf("%d", value)))
		return
	}
	e.add(otellog.Int64(key, int64(value)))
}

func (e *otelFieldEncoder) AddUint64(key string, value uint64) {
	if value > math.MaxInt64 {
		e.add(otellog.String(key, fmt.Sprintf("%d", value)))
		return
	}
	e.add(otellog.Int64(key, int64(value)))
}

func (e *otelFieldEncoder) AddUint32(key string, value uint32) {
	e.add(otellog.Int64(key, int64(value)))
}

func (e *otelFieldEncoder) AddUint16(key string, value uint16) {
	e.add(otellog.Int64(key, int64(value)))
}

func (e *otelFieldEncoder) AddUint8(key string, value uint8) {
	e.add(otellog.Int64(key, int64(value)))
}

func (e *otelFieldEncoder) AddUintptr(key string, value uintptr) {
	e.add(otellog.String(key, fmt.Sprintf("0x%x", value)))
}

func (e *otelFieldEncoder) AddReflected(key string, value any) error {
	if value == nil {
		e.add(otellog.String(key, "null"))
		return nil
	}
	b, err := json.Marshal(value)
	if err != nil {
		e.add(otellog.String(key, truncateAttr(fmt.Sprint(value))))
		return nil
	}
	e.add(otellog.String(key, truncateAttr(string(b))))
	return nil
}
func (e *otelFieldEncoder) OpenNamespace(string) {}
