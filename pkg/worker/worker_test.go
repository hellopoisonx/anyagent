package worker

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	_ "anyagent/pkg/ai/adapter/openai"
	"anyagent/pkg/bus"
	_ "anyagent/pkg/resource/builtin"
	_ "anyagent/pkg/tools/meta"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func attachTenantT(t *testing.T, tenantID string, b *bus.Bus, opts ...Option) *Service {
	t.Helper()
	svc, err := AttachTenant(tenantID, b, opts...)
	if err != nil {
		t.Fatalf("AttachTenant(%q): %v", tenantID, err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	return svc
}

func TestWorkerTenantMismatchRejected(t *testing.T) {
	b := bus.New()
	defer b.Close()
	attachTenantT(t, "tenant-a", b)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	_, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, b, rpc.EventSessionCreate, webproto.SessionCreateRequest{
		TenantID: "tenant-b",
		Adapter:  "openai",
		Model:    "m",
		APIKey:   "k",
	})
	var se *rpc.StatusError
	if !errors.As(err, &se) || se.Status != http.StatusForbidden {
		t.Fatalf("cross-tenant create err = %#v, want 403", err)
	}

	_, err = rpc.Call[webproto.CapabilitiesRequest, webproto.CapabilitiesReply](ctx, b, rpc.EventCapabilities, webproto.CapabilitiesRequest{
		TenantID: "tenant-b",
	})
	se = nil
	if !errors.As(err, &se) || se.Status != http.StatusForbidden {
		t.Fatalf("cross-tenant capabilities err = %#v, want 403", err)
	}
}

func TestWorkerMetricsBindPerInstance(t *testing.T) {
	prev := otel.GetMeterProvider()
	t.Cleanup(func() { otel.SetMeterProvider(prev) })

	collectNames := func(r *sdkmetric.ManualReader) map[string]bool {
		var rm metricdata.ResourceMetrics
		if err := r.Collect(context.Background(), &rm); err != nil {
			t.Fatalf("Collect: %v", err)
		}
		names := map[string]bool{}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				names[m.Name] = true
			}
		}
		return names
	}

	for _, tenantID := range []string{"tenant-m1", "tenant-m2"} {
		reader := sdkmetric.NewManualReader()
		mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		otel.SetMeterProvider(mp)
		t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

		b := bus.New()
		svc, err := AttachTenant(tenantID, b)
		if err != nil {
			_ = b.Close()
			t.Fatalf("%s AttachTenant: %v", tenantID, err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if _, err := rpc.Call[webproto.SessionListRequest, []webproto.SessionSummary](ctx, b, rpc.EventSessionList, webproto.SessionListRequest{}); err != nil {
			cancel()
			_ = svc.Close()
			_ = b.Close()
			t.Fatalf("%s list: %v", tenantID, err)
		}
		cancel()
		_ = svc.Close()
		_ = b.Close()

		names := collectNames(reader)
		for _, want := range []string{"anyagent.worker.requests", "anyagent.worker.request.duration"} {
			if !names[want] {
				t.Fatalf("%s missing metric %q in bound provider (got %v)", tenantID, want, names)
			}
		}
	}
}

func TestAttachTenantClosedBusReturnsError(t *testing.T) {
	b := bus.New()
	_ = b.Close()

	svc, err := AttachTenant("t-closed", b)
	if !errors.Is(err, bus.ErrClosed) || svc != nil {
		t.Fatalf("AttachTenant(closed) = (%v, %v), want (nil, bus.ErrClosed)", svc, err)
	}
}

func TestAttachManagerClosesTenantOnCloseTenantAndManagerClose(t *testing.T) {
	mgr := bus.NewManager()
	defer mgr.Close()

	wm := AttachManager(mgr)
	defer wm.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	b1 := mgr.Bus("t-one")
	b2 := mgr.Bus("t-two")

	if _, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, b1, rpc.EventSessionCreate, webproto.SessionCreateRequest{
		Adapter: "openai", Model: "m", APIKey: "k",
	}); err != nil {
		t.Fatalf("create on t-one: %v", err)
	}
	if _, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, b2, rpc.EventSessionCreate, webproto.SessionCreateRequest{
		Adapter: "openai", Model: "m", APIKey: "k",
	}); err != nil {
		t.Fatalf("create on t-two: %v", err)
	}

	wm.mu.Lock()
	svc1 := wm.services["t-one"]
	svc2 := wm.services["t-two"]
	wm.mu.Unlock()
	if svc1 == nil || svc2 == nil {
		t.Fatalf("expected tracked services for t-one and t-two, got %v / %v", svc1, svc2)
	}

	// Closing tenant one via bus.Manager must tear down svc1 cleanly via OnCloseTenant.
	mgr.CloseTenant("t-one")
	if !svc1.isClosed() {
		t.Fatal("svc1 not closed after mgr.CloseTenant")
	}
	if len(svc1.sessionSnapshot()) != 0 {
		t.Fatalf("svc1 sessions leaked after CloseTenant: %d", len(svc1.sessionSnapshot()))
	}
	if svc2.isClosed() {
		t.Fatal("svc2 closed prematurely when closing t-one")
	}

	// Closing the worker Manager closes all remaining tracked services.
	if err := wm.Close(); err != nil {
		t.Fatalf("wm.Close: %v", err)
	}
	if !svc2.isClosed() {
		t.Fatal("svc2 not closed after wm.Close")
	}
	if _, err := wm.AttachTenant("t-late", bus.New()); !errors.Is(err, bus.ErrClosed) {
		t.Fatalf("AttachTenant after wm.Close = %v, want ErrClosed", err)
	}
}

func TestSessionCreateAfterAndConcurrentClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Direct post-Close invocation must reject with 503 / ErrClosed and leak no sessions.
	b := bus.New()
	defer b.Close()
	svc, err := AttachTenant("t-post-close", b)
	if err != nil {
		t.Fatalf("AttachTenant: %v", err)
	}
	replies := make(chan rpc.ReplyEnvelope, 2)
	corrID := bus.NewCorrelationID()
	unsub, err := bus.Subscribe[rpc.ReplyEnvelope](ctx, b, string(rpc.EventReply), func(_ context.Context, e bus.Event[rpc.ReplyEnvelope]) error {
		if e.CorrelationID == corrID {
			replies <- e.Payload
		}
		return nil
	})
	if err != nil {
		t.Fatalf("subscribe reply: %v", err)
	}
	defer unsub()

	if err := svc.Close(); err != nil {
		t.Fatalf("svc.Close: %v", err)
	}
	if err := svc.onSessionCreate(ctx, bus.Event[webproto.SessionCreateRequest]{
		CorrelationID: corrID,
		Payload: webproto.SessionCreateRequest{
			Adapter: "openai", Model: "m", APIKey: "k",
		},
	}); err != nil {
		t.Fatalf("onSessionCreate reply publish err: %v", err)
	}
	select {
	case env := <-replies:
		if env.Status != http.StatusServiceUnavailable || !strings.Contains(env.Error, bus.ErrClosed.Error()) {
			t.Fatalf("post-close create reply = %+v, want 503 with %q", env, bus.ErrClosed.Error())
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for post-close create reply")
	}
	if got := len(svc.sessionSnapshot()); got != 0 {
		t.Fatalf("leaked %d sessions after Close", got)
	}

	// Concurrent create racing Service.Close must never leave sessions behind.
	for range 15 {
		rb := bus.New()
		rsvc, err := AttachTenant("t-race-close", rb)
		if err != nil {
			_ = rb.Close()
			t.Fatalf("AttachTenant: %v", err)
		}
		raceCtx, raceCancel := context.WithTimeout(ctx, 100*time.Millisecond)
		var wg sync.WaitGroup
		for range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](raceCtx, rb, rpc.EventSessionCreate, webproto.SessionCreateRequest{
					Adapter: "openai", Model: "m", APIKey: "k",
				})
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = rsvc.Close()
		}()
		wg.Wait()
		raceCancel()
		_ = rsvc.Close()
		if got := len(rsvc.sessionSnapshot()); got != 0 {
			_ = rb.Close()
			t.Fatalf("leaked %d sessions after concurrent create+close", got)
		}
		_ = rb.Close()
	}
}
