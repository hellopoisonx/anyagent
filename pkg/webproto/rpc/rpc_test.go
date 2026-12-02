package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"anyagent/pkg/bus"
	"anyagent/pkg/telemetry/otelinit"
	"anyagent/pkg/webproto"
)

func TestCallReplyOKAndReplyErrContract(t *testing.T) {
	b := bus.New()
	defer b.Close()

	unsub, err := bus.Subscribe(context.Background(), b, string(EventSessionGet), func(ctx context.Context, e bus.Event[webproto.SessionGetRequest]) error {
		switch e.Payload.ID {
		case "ok":
			return ReplyOK(ctx, b, e.CorrelationID, webproto.SessionDetail{
				ID:           "ok",
				TenantID:     "t1",
				ApprovalMode: webproto.ApprovalAsk,
				Budget:       webproto.TokenBudget{Limit: 1000, UsedPrompt: 10, UsedCompletion: 20},
			})
		case "forbidden-msg":
			return ReplyErr(ctx, b, e.CorrelationID, http.StatusForbidden, "tenant mismatch")
		case "empty-404":
			return ReplyErr(ctx, b, e.CorrelationID, http.StatusNotFound, "")
		case "weird-200":
			return ReplyErr(ctx, b, e.CorrelationID, http.StatusOK, "unexpected error with 200")
		default:
			_, pubErr := bus.Publish(bus.WithCorrelationID(ctx, e.CorrelationID), b, EventReply, QueueWebReply, ReplyEnvelope{
				Status: http.StatusOK,
				Error:  "wire error with 200",
			})
			return pubErr
		}
	})
	if err != nil {
		t.Fatalf("bus.Subscribe: %v", err)
	}
	defer unsub()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	got, err := Call[webproto.SessionGetRequest, webproto.SessionDetail](ctx, b, EventSessionGet, webproto.SessionGetRequest{ID: "ok"})
	if err != nil {
		t.Fatalf("Call(ok) err = %v", err)
	}
	if got.ID != "ok" || got.ApprovalMode != webproto.ApprovalAsk || got.Budget.Limit != 1000 || got.Budget.UsedPrompt != 10 || got.Budget.UsedCompletion != 20 {
		t.Fatalf("Call(ok) = %+v", got)
	}

	_, err = Call[webproto.SessionGetRequest, webproto.SessionDetail](ctx, b, EventSessionGet, webproto.SessionGetRequest{ID: "forbidden-msg"})
	var se *StatusError
	if !errors.As(err, &se) || se.Status != http.StatusForbidden || se.Message != "tenant mismatch" {
		t.Fatalf("Call(forbidden-msg) err = %#v, want 403 tenant mismatch", err)
	}

	_, err = Call[webproto.SessionGetRequest, webproto.SessionDetail](ctx, b, EventSessionGet, webproto.SessionGetRequest{ID: "empty-404"})
	se = nil
	if !errors.As(err, &se) || se.Status != http.StatusNotFound || se.Message != http.StatusText(http.StatusNotFound) {
		t.Fatalf("Call(empty-404) err = %#v, want 404 %q", err, http.StatusText(http.StatusNotFound))
	}

	_, err = Call[webproto.SessionGetRequest, webproto.SessionDetail](ctx, b, EventSessionGet, webproto.SessionGetRequest{ID: "weird-200"})
	se = nil
	if !errors.As(err, &se) || se.Status != http.StatusInternalServerError || se.Message != "unexpected error with 200" {
		t.Fatalf("Call(weird-200) err = %#v, want 500", err)
	}

	_, err = Call[webproto.SessionGetRequest, webproto.SessionDetail](ctx, b, EventSessionGet, webproto.SessionGetRequest{ID: "raw-200-err"})
	se = nil
	if !errors.As(err, &se) || se.Status != http.StatusInternalServerError || se.Message != "wire error with 200" {
		t.Fatalf("Call(raw-200-err) err = %#v, want 500", err)
	}
}

func TestStatusCodeMappings(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"nil", nil, http.StatusOK},
		{"invalid_arg", fmt.Errorf("bad: %w", bus.ErrInvalidArgument), http.StatusBadRequest},
		{"unauthenticated", fmt.Errorf("auth: %w", bus.ErrUnauthenticated), http.StatusUnauthorized},
		{"permission_denied", fmt.Errorf("perm: %w", bus.ErrPermissionDenied), http.StatusForbidden},
		{"deadline", context.DeadlineExceeded, http.StatusGatewayTimeout},
		{"canceled", context.Canceled, StatusClientClosedRequest},
		{"closed", bus.ErrClosed, http.StatusServiceUnavailable},
		{"status_err", &StatusError{Status: http.StatusConflict, Message: "busy"}, http.StatusConflict},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, _ := StatusCode(tc.err); got != tc.want {
				t.Fatalf("StatusCode(%v) = %d, want %d", tc.err, got, tc.want)
			}
		})
	}
}

func TestCallMetricsDistinguishWorkerErrorsAndSuccess(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	shutdown, enabled, err := otelinit.Init(context.Background(), otelinit.Config{
		ServiceName:  "webproto-metrics-test",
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

	mgr := bus.NewManager()
	defer mgr.Close()
	b := mgr.Bus("t-metrics")

	unsub, err := bus.Subscribe[webproto.SessionGetRequest](context.Background(), b, string(EventSessionGet), func(ctx context.Context, e bus.Event[webproto.SessionGetRequest]) error {
		switch e.Payload.ID {
		case "ok":
			return ReplyOK(ctx, b, e.CorrelationID, webproto.SessionSummary{ID: "ok", TenantID: "t-metrics"})
		case "not-found":
			return ReplyErr(ctx, b, e.CorrelationID, http.StatusNotFound, "unknown agent not-found")
		case "status-500-no-msg":
			return ReplyErr(ctx, b, e.CorrelationID, http.StatusInternalServerError, "")
		case "bad-json":
			_, err := bus.Publish(bus.WithCorrelationID(ctx, e.CorrelationID), b, EventReply, QueueWebReply, ReplyEnvelope{
				Status: http.StatusOK,
				Data:   json.RawMessage(`"not-an-object"`),
			})
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("bus.Subscribe: %v", err)
	}
	defer unsub()

	ctx := context.Background()
	got, err := Call[webproto.SessionGetRequest, webproto.SessionSummary](ctx, b, EventSessionGet, webproto.SessionGetRequest{ID: "ok"})
	if err != nil || got.ID != "ok" {
		t.Fatalf("ok call = (%+v, %v)", got, err)
	}

	_, err = Call[webproto.SessionGetRequest, webproto.SessionSummary](ctx, b, EventSessionGet, webproto.SessionGetRequest{ID: "not-found"})
	if st, msg := StatusCode(err); st != http.StatusNotFound || msg != "unknown agent not-found" {
		t.Fatalf("not-found call = (%d, %q, %v)", st, msg, err)
	}

	_, err = Call[webproto.SessionGetRequest, webproto.SessionSummary](ctx, b, EventSessionGet, webproto.SessionGetRequest{ID: "status-500-no-msg"})
	if st, msg := StatusCode(err); st != http.StatusInternalServerError || msg == "" {
		t.Fatalf("500 call = (%d, %q, %v)", st, msg, err)
	}

	_, err = Call[webproto.SessionGetRequest, webproto.SessionSummary](ctx, b, EventSessionGet, webproto.SessionGetRequest{ID: "bad-json"})
	if st, _ := StatusCode(err); err == nil || st != http.StatusInternalServerError {
		t.Fatalf("bad-json call = (%d, %v), want 500 decode error", st, err)
	}

	shortCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	defer cancel()
	_, err = Call[webproto.SessionListRequest, []webproto.SessionSummary](shortCtx, b, EventSessionList, webproto.SessionListRequest{})
	if st, _ := StatusCode(err); !errors.Is(err, context.DeadlineExceeded) || st != http.StatusGatewayTimeout {
		t.Fatalf("timeout call = (%d, %v), want 504 DeadlineExceeded", st, err)
	}

	closedBus := mgr.Bus("t-closed")
	_ = closedBus.Close()
	_, err = Call[webproto.SessionListRequest, []webproto.SessionSummary](ctx, closedBus, EventSessionList, webproto.SessionListRequest{})
	if st, _ := StatusCode(err); !errors.Is(err, bus.ErrClosed) || st != http.StatusServiceUnavailable {
		t.Fatalf("closed bus call = (%d, %v), want 503 ErrClosed", st, err)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	counts := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "anyagent.bus.calls" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				if v, ok := dp.Attributes.Value(attribute.Key("status")); ok {
					counts[v.AsString()] += dp.Value
				}
			}
		}
	}
	if counts["ok"] != 1 || counts["timeout"] != 1 || counts["error"] != 4 {
		t.Fatalf("call metric counts = %v, want ok=1 timeout=1 error=4", counts)
	}
}
