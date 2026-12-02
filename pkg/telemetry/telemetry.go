// Package telemetry provides lightweight W3C trace context propagation helpers
// across HTTP headers and bus event maps without pulling OpenTelemetry SDK or
// OTLP exporter dependencies into runtime packages. Binary entrypoints should
// initialize SDK providers via pkg/telemetry/otelinit.
package telemetry

import (
	"context"
	"net/http"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// InjectMap serializes the W3C trace context from ctx into a map suitable for
// transport across bus boundaries. Returns nil when ctx carries no span.
func InjectMap(ctx context.Context) map[string]string {
	if ctx == nil {
		return nil
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	if len(carrier) == 0 {
		return nil
	}
	return carrier
}

func ExtractMap(ctx context.Context, carrier map[string]string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(carrier) == 0 {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(carrier))
}

func InjectHeaders(ctx context.Context, h http.Header) {
	if ctx == nil || h == nil {
		return
	}
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(h))
}

func ExtractHeaders(ctx context.Context, h http.Header) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(h) == 0 {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, propagation.HeaderCarrier(h))
}
