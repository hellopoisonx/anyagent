package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	_ "anyagent/pkg/ai/adapter/openai"
	"anyagent/pkg/bus"
	_ "anyagent/pkg/tools/meta"
)

func TestWorkerHTTPServerPinnedTenantAndLifecycle(t *testing.T) {
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		msg, _ := json.Marshal([]map[string]any{{
			"type": "message", "id": "m1", "role": "assistant", "status": "completed",
			"content": []map[string]any{{"type": "output_text", "text": "sandbox ok", "annotations": []any{}}},
		}})
		resp, _ := json.Marshal(map[string]any{
			"type": "response.completed",
			"response": map[string]any{
				"id": "r1", "object": "response", "created_at": 1,
				"status": "completed", "model": "m", "output": json.RawMessage(msg),
			},
		})
		_, _ = w.Write([]byte("data: " + string(resp) + "\n\n"))
	}))
	defer provider.Close()

	ln, err := bus.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srv, mgr := NewHTTPServer(ln.Addr().String(), "tenant-alpha")
	defer mgr.Close()
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve: %v", err)
		}
	}()
	defer srv.Close()

	target := "http://" + ln.Addr().String()
	healthResp, err := http.Get(target + "/healthz")
	if err != nil || healthResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz = %v, %v", healthResp, err)
	}
	healthResp.Body.Close()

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

	status, created, errMsg, err := bus.Call[bus.SessionCreateRequest, bus.SessionSummary](ctx, clientBus, bus.EventSessionCreate, bus.SessionCreateRequest{
		TenantID: "tenant-alpha",
		Adapter:  "openai",
		Model:    "m",
		APIKey:   "k",
		BaseURL:  provider.URL,
	})
	if err != nil || status != http.StatusCreated {
		t.Fatalf("create = (%d, %q, %v)", status, errMsg, err)
	}

	frames := make(chan bus.RunFrame, 16)
	runID := bus.NewTraceID()
	unsub := bus.Subscribe[bus.RunFrame](clientBus, string(bus.EventRunFrame), func(_ context.Context, e bus.Event[bus.RunFrame]) error {
		if e.TraceID == runID {
			frames <- e.Payload
		}
		return nil
	})
	defer unsub()

	status, _, errMsg, err = bus.CallWithTrace[bus.RunStartRequest, bus.RunStartReply](ctx, clientBus, runID, bus.EventRunStart, bus.RunStartRequest{
		ID:    created.ID,
		Input: "hello",
	})
	if err != nil || status != http.StatusOK {
		t.Fatalf("run start = (%d, %q, %v)", status, errMsg, err)
	}

	var sawDone bool
	for !sawDone {
		select {
		case f := <-frames:
			if len(f.Data) > 0 {
				var ev map[string]any
				_ = json.Unmarshal(f.Data, &ev)
				if ev["type"] == "done" && ev["output"] == "sandbox ok" {
					sawDone = true
				}
			}
			if f.EOF {
				if !sawDone {
					t.Fatal("EOF before done event")
				}
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for worker stream")
		}
	}
}

func TestWorkerHTTPServerWarmPoolFirstTenantLatch(t *testing.T) {
	ln, err := bus.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srv, mgr := NewHTTPServer(ln.Addr().String(), "")
	defer mgr.Close()
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve: %v", err)
		}
	}()
	defer srv.Close()

	target := "http://" + ln.Addr().String()

	// Pre-warmed pod must report /healthz ok before any tenant claims it.
	healthResp, err := http.Get(target + "/healthz")
	if err != nil || healthResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz (unbound) = %v, %v", healthResp, err)
	}
	healthResp.Body.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// First claiming tenant latches the worker.
	clientBus, err := bus.DialTenant(ctx, target, "tenant-warm-a")
	if err != nil {
		t.Fatalf("DialTenant(tenant-warm-a): %v", err)
	}
	defer clientBus.Close()

	// Subsequent cross-tenant access must be denied.
	if _, err := bus.DialTenant(ctx, target, "tenant-warm-b"); err == nil {
		t.Fatal("DialTenant(tenant-warm-b) succeeded on warm worker latched to tenant-warm-a")
	}

	// Latched worker serves session creation for the claiming tenant.
	status, created, errMsg, err := bus.Call[bus.SessionCreateRequest, bus.SessionSummary](ctx, clientBus, bus.EventSessionCreate, bus.SessionCreateRequest{
		TenantID: "tenant-warm-a",
		Adapter:  "openai",
		Model:    "m",
		APIKey:   "k",
	})
	if err != nil || status != http.StatusCreated || created.TenantID != "tenant-warm-a" {
		t.Fatalf("create = (%d, %+v, %q, %v)", status, created, errMsg, err)
	}
}
