package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	_ "anyagent/pkg/ai/adapter/openai"
	"anyagent/pkg/ai/aitest"
	"anyagent/pkg/bus"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func startWorkerHTTPServerT(t *testing.T, tenantID string, opts ...Option) (string, *bus.Manager) {
	t.Helper()
	ln, err := bus.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srv, mgr := NewHTTPServer(ln.Addr().String(), tenantID, opts...)
	t.Cleanup(func() {
		_ = srv.Close()
		_ = mgr.Close()
	})
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve: %v", err)
		}
	}()
	return "http://" + ln.Addr().String(), mgr
}

func getProbeJSON(t *testing.T, url string) (int, map[string]string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	var body map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode %s: %v", url, err)
	}
	return resp.StatusCode, body
}

func TestWorkerHTTPServerPinnedTenantAndLifecycle(t *testing.T) {
	provider := aitest.NewStaticServer(t, "sandbox ok")
	target, _ := startWorkerHTTPServerT(t, "tenant-alpha")

	code, health := getProbeJSON(t, target+"/healthz")
	if code != http.StatusOK || health["status"] != "ok" || health["tenantID"] != "tenant-alpha" {
		t.Fatalf("GET /healthz = (%d, %v)", code, health)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Cross-tenant spoofing against pinned worker must fail.
	if _, err := bus.DialTenant(ctx, target, "tenant-beta"); err == nil {
		t.Fatal("DialTenant(tenant-beta) succeeded on tenant-alpha worker, want error")
	}

	clientBus, err := bus.DialTenant(ctx, target, "tenant-alpha")
	if err != nil {
		t.Fatalf("DialTenant(tenant-alpha): %v", err)
	}
	defer clientBus.Close()

	created, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, clientBus, rpc.EventSessionCreate, webproto.SessionCreateRequest{
		TenantID: "tenant-alpha",
		Adapter:  "openai",
		Model:    "m",
		APIKey:   "k",
		BaseURL:  provider.URL,
	})
	if err != nil {
		t.Fatalf("create err = %v", err)
	}

	frames := make(chan webproto.RunFrame, 16)
	runID := bus.NewCorrelationID()
	unsub, err := bus.Subscribe[webproto.RunFrame](ctx, clientBus, string(rpc.EventRunFrame), func(_ context.Context, e bus.Event[webproto.RunFrame]) error {
		if e.CorrelationID == runID {
			frames <- e.Payload
		}
		return nil
	})
	if err != nil {
		t.Fatalf("subscribe frames: %v", err)
	}
	defer unsub()

	if _, err := rpc.CallWithCorrelation[webproto.RunStartRequest, webproto.RunStartReply](ctx, clientBus, runID, rpc.EventRunStart, webproto.RunStartRequest{
		ID:    created.ID,
		Input: "hello",
	}); err != nil {
		t.Fatalf("run start err = %v", err)
	}

	var sawDone bool
	for !sawDone {
		select {
		case f := <-frames:
			if f.Event != nil && f.Event.Type == webproto.KindDone && f.Event.Output == "sandbox ok" {
				sawDone = true
			}
			if f.EOF && !sawDone {
				t.Fatal("EOF before done event")
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for worker stream")
		}
	}
}

func TestWorkerHTTPServerWarmPoolFirstTenantLatch(t *testing.T) {
	target, _ := startWorkerHTTPServerT(t, "")

	code, health := getProbeJSON(t, target+"/healthz")
	if code != http.StatusOK || health["tenantID"] != "" {
		t.Fatalf("GET /healthz (unbound) = (%d, %v)", code, health)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	clientBus, err := bus.DialTenant(ctx, target, "tenant-warm-a")
	if err != nil {
		t.Fatalf("DialTenant(tenant-warm-a): %v", err)
	}
	defer clientBus.Close()

	if _, err := bus.DialTenant(ctx, target, "tenant-warm-b"); err == nil {
		t.Fatal("DialTenant(tenant-warm-b) succeeded on warm worker latched to tenant-warm-a")
	}

	code, health = getProbeJSON(t, target+"/healthz")
	if code != http.StatusOK || health["tenantID"] != "tenant-warm-a" {
		t.Fatalf("GET /healthz (latched) = (%d, %v)", code, health)
	}

	created, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, clientBus, rpc.EventSessionCreate, webproto.SessionCreateRequest{
		TenantID: "tenant-warm-a",
		Adapter:  "openai",
		Model:    "m",
		APIKey:   "k",
	})
	if err != nil || created.TenantID != "tenant-warm-a" {
		t.Fatalf("create = (%+v, %v)", created, err)
	}
}

func TestWorkerHTTPServerReadyzAndManagerClose(t *testing.T) {
	target, mgr := startWorkerHTTPServerT(t, "tenant-ready")

	code, ready := getProbeJSON(t, target+"/readyz")
	if code != http.StatusOK || ready["status"] != "ready" || ready["tenantID"] != "tenant-ready" {
		t.Fatalf("GET /readyz (open) = (%d, %v)", code, ready)
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}

	code, ready = getProbeJSON(t, target+"/readyz")
	if code != http.StatusServiceUnavailable || ready["status"] != "not_ready" {
		t.Fatalf("GET /readyz (closed) = (%d, %v), want 503 not_ready", code, ready)
	}
}

func TestWorkerHTTPServerBusServerOptionsAuthAndDisableCloseTenant(t *testing.T) {
	const secret = "worker-bus-secret"
	target, _ := startWorkerHTTPServerT(t, "tenant-auth",
		WithBusServerOptions(
			bus.WithServerAuthToken(secret),
			bus.WithDisableCloseTenant(),
		),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Unauthenticated and wrong-token dials are rejected.
	if _, err := bus.DialTenant(ctx, target, "tenant-auth"); !errors.Is(err, bus.ErrUnauthenticated) {
		t.Fatalf("DialTenant(no token) err = %v, want ErrUnauthenticated", err)
	}
	if _, err := bus.DialTenant(ctx, target, "tenant-auth", bus.WithClientAuthToken("wrong")); !errors.Is(err, bus.ErrUnauthenticated) {
		t.Fatalf("DialTenant(wrong token) err = %v, want ErrUnauthenticated", err)
	}
	// Wrong tenant with valid token still enforces tenant pinning.
	if _, err := bus.DialTenant(ctx, target, "tenant-other", bus.WithClientAuthToken(secret)); !errors.Is(err, bus.ErrPermissionDenied) {
		t.Fatalf("DialTenant(wrong tenant) err = %v, want ErrPermissionDenied", err)
	}

	clientBus, err := bus.DialTenant(ctx, target, "tenant-auth", bus.WithClientAuthToken(secret))
	if err != nil {
		t.Fatalf("DialTenant(valid): %v", err)
	}
	defer clientBus.Close()

	if _, err := rpc.Call[webproto.SessionListRequest, []webproto.SessionSummary](ctx, clientBus, rpc.EventSessionList, webproto.SessionListRequest{}); err != nil {
		t.Fatalf("session list with valid auth: %v", err)
	}

	// Remote CloseTenant must be blocked by WithDisableCloseTenant, leaving the tenant active.
	remoteMgr, err := bus.DialRemoteManager(ctx, target, bus.WithClientAuthToken(secret))
	if err != nil {
		t.Fatalf("DialRemoteManager: %v", err)
	}
	defer remoteMgr.Close()
	remoteMgr.CloseTenant("tenant-auth")

	if _, err := rpc.Call[webproto.SessionListRequest, []webproto.SessionSummary](ctx, clientBus, rpc.EventSessionList, webproto.SessionListRequest{}); err != nil {
		t.Fatalf("session list after blocked remote CloseTenant failed: %v", err)
	}
}
