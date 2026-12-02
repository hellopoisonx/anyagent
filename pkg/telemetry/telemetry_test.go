package telemetry

import (
	"context"
	"net/http"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func TestInjectExtractMapAndHeadersRoundTrip(t *testing.T) {
	prev := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	t.Cleanup(func() { otel.SetTextMapPropagator(prev) })

	if got := InjectMap(context.Background()); got != nil {
		t.Fatalf("expected nil carrier for unspanned context, got %v", got)
	}
	if got := InjectMap(nil); got != nil {
		t.Fatalf("expected nil carrier for nil context, got %v", got)
	}

	tid, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	sid, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
	})
	parentCtx := trace.ContextWithSpanContext(context.Background(), sc)

	carrier := InjectMap(parentCtx)
	if carrier["traceparent"] == "" {
		t.Fatalf("expected traceparent in map carrier, got %v", carrier)
	}
	extracted := ExtractMap(context.Background(), carrier)
	gotSC := trace.SpanContextFromContext(extracted)
	if gotSC.TraceID() != tid || gotSC.SpanID() != sid {
		t.Fatalf("ExtractMap got (%s, %s), want (%s, %s)", gotSC.TraceID(), gotSC.SpanID(), tid, sid)
	}

	h := http.Header{}
	InjectHeaders(parentCtx, h)
	if h.Get("Traceparent") == "" {
		t.Fatalf("expected Traceparent header, got %v", h)
	}
	hCtx := ExtractHeaders(context.Background(), h)
	gotHSC := trace.SpanContextFromContext(hCtx)
	if gotHSC.TraceID() != tid || gotHSC.SpanID() != sid {
		t.Fatalf("ExtractHeaders got (%s, %s), want (%s, %s)", gotHSC.TraceID(), gotHSC.SpanID(), tid, sid)
	}
}
