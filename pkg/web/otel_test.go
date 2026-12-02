package web

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/global"
	lognoop "go.opentelemetry.io/otel/log/noop"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"anyagent/pkg/telemetry/otelinit"
)

type inMemoryLogExporter struct {
	mu      sync.Mutex
	records []sdklog.Record
}

func (e *inMemoryLogExporter) Export(_ context.Context, records []sdklog.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, r := range records {
		e.records = append(e.records, r.Clone())
	}
	return nil
}

func (e *inMemoryLogExporter) Shutdown(context.Context) error   { return nil }
func (e *inMemoryLogExporter) ForceFlush(context.Context) error { return nil }

func (e *inMemoryLogExporter) snapshot() []sdklog.Record {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]sdklog.Record, len(e.records))
	copy(out, e.records)
	return out
}

func TestOpenTelemetryEndToEndTraceAndMetrics(t *testing.T) {
	registerTestTool()

	spanExp := tracetest.NewInMemoryExporter()
	metricReader := sdkmetric.NewManualReader()
	logExp := &inMemoryLogExporter{}
	shutdown, enabled, err := otelinit.Init(context.Background(), otelinit.Config{
		ServiceName:   "anyagent-e2e",
		TraceExporter: spanExp,
		MetricReader:  metricReader,
		LogExporter:   logExp,
	})
	if err != nil || !enabled {
		t.Fatalf("telemetry.Init: enabled=%v err=%v", enabled, err)
	}
	t.Cleanup(func() {
		_ = shutdown(context.Background())
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
		global.SetLoggerProvider(lognoop.NewLoggerProvider())
	})

	fake := &fakeProvider{script: []string{toolTurn(), textTurn("All done: ", "echo worked.")}}
	provider := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer provider.Close()

	buses := newWorkerBuses(t)
	httpSrv := httptest.NewServer(New(buses, WithInsecureNoAuth()).Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 30 * time.Second}

	healthResp, err := client.Get(httpSrv.URL + "/healthz")
	if err != nil || healthResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz: resp=%v err=%v", healthResp, err)
	}
	healthResp.Body.Close()

	create := postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{
		"tenantID": "tenant-alpha", "adapter": "openai", "model": "gpt-test", "apiKey": "test", "baseURL": provider.URL,
	})
	if create.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(create.Body)
		t.Fatalf("create agent: status %d body %s", create.StatusCode, body)
	}
	var created struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(create.Body).Decode(&created)
	create.Body.Close()

	run := postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/runs", map[string]string{
		"input": "run echo tool",
	})
	if run.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(run.Body)
		t.Fatalf("run: status %d body %s", run.StatusCode, body)
	}
	_ = sseEvents(t, run)
	run.Body.Close()

	// Collect metrics and spans before shutdown (InMemoryExporter resets on Shutdown).
	var rm metricdata.ResourceMetrics
	if err := metricReader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	spans := spanExp.GetSpans()
	if err := shutdown(context.Background()); err != nil {
		t.Fatalf("telemetry shutdown: %v", err)
	}
	byName := make(map[string]tracetest.SpanStub)
	for _, sp := range spans {
		byName[sp.Name] = sp
	}
	httpRunSpan, ok := byName["POST /api/agents/:id/runs"]
	if !ok {
		t.Fatalf("missing HTTP run span; got spans: %v", spanNames(spans))
	}
	if _, traced := byName["GET /healthz"]; traced {
		t.Fatalf("expected /healthz to skip tracing, got spans: %v", spanNames(spans))
	}
	required := []string{
		"agent.run",
		"agent.turn",
		"ctxmgr.assemble",
		"chat gpt-test",
		"execute_tool echo",
	}
	for _, name := range required {
		sp, exists := byName[name]
		if !exists {
			t.Fatalf("missing span %q; got spans: %v", name, spanNames(spans))
		}
		if sp.SpanContext.TraceID() != httpRunSpan.SpanContext.TraceID() {
			t.Fatalf("span %q traceID=%s does not match HTTP run traceID=%s",
				name, sp.SpanContext.TraceID(), httpRunSpan.SpanContext.TraceID())
		}
	}
	if byName["agent.run"].Parent.SpanID() != httpRunSpan.SpanContext.SpanID() {
		t.Fatalf("agent.run parent=%s, want HTTP run span=%s",
			byName["agent.run"].Parent.SpanID(), httpRunSpan.SpanContext.SpanID())
	}
	hasBusEvent := false
	for _, sp := range spans {
		for _, ev := range sp.Events {
			if ev.Name == "bus.publish" {
				hasBusEvent = true
				break
			}
		}
	}
	if !hasBusEvent {
		t.Fatalf("expected at least one bus.publish span event across trace spans")
	}

	metricNames := make(map[string]bool)
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			metricNames[m.Name] = true
		}
	}
	sawTenantAlphaWorker := false
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "anyagent.worker.up" {
				if g, ok := m.Data.(metricdata.Gauge[int64]); ok {
					for _, dp := range g.DataPoints {
						if v, ok := dp.Attributes.Value("anyagent.tenant_id"); ok && v.AsString() == "tenant-alpha" && dp.Value == 1 {
							sawTenantAlphaWorker = true
						}
					}
				}
			}
		}
	}
	if !sawTenantAlphaWorker {
		t.Fatalf("missing anyagent.worker.up=1 datapoint for tenant-alpha")
	}
	for _, want := range []string{
		"anyagent.runs",
		"anyagent.run.duration",
		"gen_ai.client.operation.duration",
		"anyagent.tool.calls",
		"anyagent.tool.duration",
		"http.server.request.duration",
		"anyagent.bus.events.published",
		"anyagent.bus.handler.calls",
		"anyagent.bus.handler.duration",
		"anyagent.bus.queue.depth",
		"anyagent.worker.up",
		"anyagent.worker.sessions",
		"anyagent.worker.runs.active",
		"anyagent.worker.approvals.pending",
		"anyagent.worker.routines",
		"anyagent.worker.uptime",
		"anyagent.worker.requests",
		"anyagent.worker.request.duration",
	} {
		if !metricNames[want] {
			t.Fatalf("missing metric %q; got %v", want, metricNames)
		}
	}

	logRecords := logExp.snapshot()
	var rawCtxCount, rawReqCount, zapBusCount int
	for _, r := range logRecords {
		attrs := make(map[string]string)
		r.WalkAttributes(func(kv otellog.KeyValue) bool {
			attrs[kv.Key] = kv.Value.String()
			return true
		})
		switch attrs["anyagent.log_kind"] {
		case "raw_context":
			rawCtxCount++
			if attrs["anyagent.tenant_id"] != "tenant-alpha" {
				t.Fatalf("raw_context tenant=%q, want tenant-alpha", attrs["anyagent.tenant_id"])
			}
			if r.TraceID() != httpRunSpan.SpanContext.TraceID() {
				t.Fatalf("raw_context traceID=%s, want %s", r.TraceID(), httpRunSpan.SpanContext.TraceID())
			}
			var parsed struct {
				Inputs []json.RawMessage `json:"inputs"`
			}
			if err := json.Unmarshal([]byte(r.Body().AsString()), &parsed); err != nil || len(parsed.Inputs) == 0 {
				t.Fatalf("invalid raw_context JSON body: err=%v body=%s", err, r.Body().AsString())
			}
		case "raw_request_payload":
			rawReqCount++
			if attrs["anyagent.tenant_id"] != "tenant-alpha" || attrs["gen_ai.request.model"] != "gpt-test" {
				t.Fatalf("unexpected raw_request_payload attrs: %v", attrs)
			}
			if r.TraceID() != httpRunSpan.SpanContext.TraceID() {
				t.Fatalf("raw_request_payload traceID=%s, want %s", r.TraceID(), httpRunSpan.SpanContext.TraceID())
			}
			body := r.Body().AsString()
			var payload map[string]any
			if err := json.Unmarshal([]byte(body), &payload); err != nil {
				t.Fatalf("invalid raw_request_payload JSON: %v", err)
			}
			if payload["model"] != "gpt-test" || payload["stream"] != true {
				t.Fatalf("unexpected wire payload: model=%v stream=%v", payload["model"], payload["stream"])
			}
			if strings.Contains(body, "Authorization") || strings.Contains(body, "Bearer") {
				t.Fatalf("raw_request_payload leaked auth header: %s", body)
			}
		default:
			if r.Body().AsString() == "bus: event published" {
				zapBusCount++
			}
		}
	}
	if rawCtxCount < 2 {
		t.Fatalf("expected >= 2 raw_context OTel logs (2 turns), got %d", rawCtxCount)
	}
	if rawReqCount < 2 {
		t.Fatalf("expected >= 2 raw_request_payload OTel logs (2 turns), got %d", rawReqCount)
	}
	if zapBusCount == 0 {
		t.Fatalf("expected zap bus logs exported to OTel, got 0")
	}
}

func spanNames(spans tracetest.SpanStubs) []string {
	out := make([]string, 0, len(spans))
	for _, sp := range spans {
		out = append(out, sp.Name)
	}
	return out
}
