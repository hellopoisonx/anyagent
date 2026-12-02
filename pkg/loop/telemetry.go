package loop

import (
	"context"
	"encoding/json"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
)

type loopMetrics struct {
	runCounter  metric.Int64Counter
	runDuration metric.Float64Histogram
	llmDuration metric.Float64Histogram
}

func newLoopMetrics() loopMetrics {
	m := otel.Meter("anyagent/loop")
	runCounter, _ := m.Int64Counter("anyagent.runs", metric.WithDescription("Total agent runs"))
	runDuration, _ := m.Float64Histogram("anyagent.run.duration", metric.WithUnit("s"), metric.WithDescription("Agent run duration"))
	llmDuration, _ := m.Float64Histogram("gen_ai.client.operation.duration", metric.WithUnit("s"), metric.WithDescription("GenAI client operation duration"))
	return loopMetrics{
		runCounter:  runCounter,
		runDuration: runDuration,
		llmDuration: llmDuration,
	}
}

func (l *Loop) startRunTelemetry(ctx context.Context) (context.Context, func(turns int, err error)) {
	runStart := time.Now()
	ctx, runSpan := otel.Tracer("anyagent/loop").Start(ctx, "agent.run",
		trace.WithAttributes(
			attribute.String("anyagent.tenant_id", l.ctx.TenantID),
			attribute.String("anyagent.agent_id", l.ctx.ID),
			attribute.String("anyagent.run_id", bus.CorrelationIDFrom(ctx)),
			attribute.String("gen_ai.system", string(l.opts.Adapter)),
			attribute.String("gen_ai.request.model", l.opts.Model),
			attribute.Int("anyagent.max_turns", l.opts.MaxTurns),
		),
	)
	ctx = logs.WithContextAttrs(ctx,
		otellog.String("anyagent.tenant_id", l.ctx.TenantID),
		otellog.String("anyagent.agent_id", l.ctx.ID),
		otellog.String("anyagent.run_id", bus.CorrelationIDFrom(ctx)),
		otellog.String("gen_ai.system", string(l.opts.Adapter)),
		otellog.String("gen_ai.request.model", l.opts.Model),
	)
	finish := func(turns int, runErr error) {
		status := "ok"
		elapsed := time.Since(runStart)
		if runErr != nil {
			status = "error"
			runSpan.RecordError(runErr)
			runSpan.SetStatus(codes.Error, runErr.Error())
			logs.Warn("loop: run failed",
				logs.TraceField(ctx),
				zap.String("anyagent.tenant_id", l.ctx.TenantID),
				zap.String("agent_id", l.ctx.ID),
				zap.String("run_id", bus.CorrelationIDFrom(ctx)),
				zap.Int("turns", turns),
				zap.Duration("elapsed", elapsed),
				zap.Error(runErr),
			)
		} else {
			logs.Info("loop: run completed",
				logs.TraceField(ctx),
				zap.String("anyagent.tenant_id", l.ctx.TenantID),
				zap.String("agent_id", l.ctx.ID),
				zap.String("run_id", bus.CorrelationIDFrom(ctx)),
				zap.Int("turns", turns),
				zap.Duration("elapsed", elapsed),
			)
		}
		runSpan.SetAttributes(attribute.Int("anyagent.turns", turns))
		runSpan.End()
		attrs := metric.WithAttributes(
			attribute.String("anyagent.tenant_id", l.ctx.TenantID),
			attribute.String("gen_ai.system", string(l.opts.Adapter)),
			attribute.String("gen_ai.request.model", l.opts.Model),
			attribute.String("status", status),
		)
		l.metrics.runCounter.Add(ctx, 1, attrs)
		l.metrics.runDuration.Record(ctx, elapsed.Seconds(), attrs)
	}
	return ctx, finish
}

func (l *Loop) emitRawContext(ctx context.Context, turn int, inputs []ai.Input) {
	if !logs.OTelEnabled(ctx, otellog.SeverityInfo) {
		return
	}
	encoded, err := ai.EncodeInputs(inputs)
	if err != nil {
		logs.FromContext(ctx).Warn("loop: encode raw context failed", zap.Int("turn", turn), zap.Error(err))
		return
	}
	raw, err := json.Marshal(struct {
		TenantID    string         `json:"tenant_id"`
		AgentID     string         `json:"agent_id"`
		RunID       string         `json:"run_id"`
		Turn        int            `json:"turn"`
		Adapter     string         `json:"adapter"`
		Model       string         `json:"model"`
		InputsCount int            `json:"inputs_count"`
		Inputs      []ai.InputJSON `json:"inputs"`
	}{
		TenantID:    l.ctx.TenantID,
		AgentID:     l.ctx.ID,
		RunID:       bus.CorrelationIDFrom(ctx),
		Turn:        turn,
		Adapter:     string(l.opts.Adapter),
		Model:       l.opts.Model,
		InputsCount: len(inputs),
		Inputs:      encoded,
	})
	if err != nil {
		return
	}
	logs.EmitPayload(ctx, otellog.SeverityInfo, "anyagent.context.raw", raw,
		otellog.String("anyagent.log_kind", "raw_context"),
		otellog.Int("anyagent.context.inputs", len(inputs)),
	)
}
