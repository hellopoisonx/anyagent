package web

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/zap/zapcore"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/telemetry/otelinit"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func TestWebAuthFailClosedAndTenantIsolation(t *testing.T) {
	registerTestTool()

	// 1. New(buses) without auth or WithInsecureNoAuth fails closed on /api/* and /ui/*.
	buses := bus.NewManager()
	defer buses.Close()
	closedSrv := httptest.NewServer(New(buses).Routes())
	defer closedSrv.Close()
	client := &http.Client{Timeout: 5 * time.Second}

	for _, path := range []string{"/api/agents", "/api/capabilities", "/ui/agents", "/ui/capabilities"} {
		resp, err := client.Get(closedSrv.URL + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("unauthenticated GET %s status = %d, want 401", path, resp.StatusCode)
		}
	}
	if resp, err := client.Get(closedSrv.URL + "/healthz"); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /healthz = %v, %v, want 200", resp, err)
	} else {
		resp.Body.Close()
	}

	// 2. Token-to-tenant isolation with strict enforcement + admin "*" token.
	authBuses := newWorkerBuses(t)
	authSrv := httptest.NewServer(New(authBuses, WithTokenTenants(map[string]string{
		"tok-a":     "tenant-a",
		"tok-b":     "tenant-b",
		"tok-admin": "*",
	})).Routes())
	defer authSrv.Close()

	doReq := func(method, path, token, tenantHdr, body string) *http.Response {
		t.Helper()
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, authSrv.URL+path, r)
		if err != nil {
			t.Fatalf("new req: %v", err)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if tenantHdr != "" {
			req.Header.Set(bus.HeaderTenantID, tenantHdr)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return resp
	}

	// Missing/invalid token -> 401.
	for _, tok := range []string{"", "wrong-token"} {
		resp := doReq(http.MethodGet, "/api/agents", tok, "", "")
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("GET /api/agents tok=%q status = %d, want 401", tok, resp.StatusCode)
		}
	}

	// Spoofed X-Anyagent-Tenant header -> 403.
	resp := doReq(http.MethodGet, "/api/agents", "tok-a", "tenant-b", "")
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("spoofed header status = %d, want 403", resp.StatusCode)
	}

	// Cross-tenant POST /api/agents -> 403.
	resp = doReq(http.MethodPost, "/api/agents", "tok-a", "", `{"tenantID":"tenant-b","adapter":"openai","model":"m","apiKey":"k"}`)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-tenant POST /api/agents status = %d, want 403", resp.StatusCode)
	}

	// Create one agent in tenant-a (defaulted from token) and one in tenant-b.
	respA := doReq(http.MethodPost, "/api/agents", "tok-a", "", `{"adapter":"openai","model":"m","apiKey":"k"}`)
	var createdA struct {
		ID       string `json:"id"`
		TenantID string `json:"tenantID"`
	}
	_ = json.NewDecoder(respA.Body).Decode(&createdA)
	respA.Body.Close()
	if respA.StatusCode != http.StatusCreated || createdA.TenantID != "tenant-a" || createdA.ID == "" {
		t.Fatalf("create tenant-a = %d %+v", respA.StatusCode, createdA)
	}

	respB := doReq(http.MethodPost, "/api/agents", "tok-b", "", `{"adapter":"openai","model":"m","apiKey":"k"}`)
	var createdB struct {
		ID       string `json:"id"`
		TenantID string `json:"tenantID"`
	}
	_ = json.NewDecoder(respB.Body).Decode(&createdB)
	respB.Body.Close()
	if respB.StatusCode != http.StatusCreated || createdB.TenantID != "tenant-b" || createdB.ID == "" {
		t.Fatalf("create tenant-b = %d %+v", respB.StatusCode, createdB)
	}

	// tok-a listing sees only tenant-a's agent.
	listA := doReq(http.MethodGet, "/api/agents", "tok-a", "", "")
	var agentsA []webproto.SessionSummary
	_ = json.NewDecoder(listA.Body).Decode(&agentsA)
	listA.Body.Close()
	if listA.StatusCode != http.StatusOK || len(agentsA) != 1 || agentsA[0].ID != createdA.ID {
		t.Fatalf("tenant-a list = %d %+v, want only %s", listA.StatusCode, agentsA, createdA.ID)
	}

	// tok-a cannot get tenant-b's agent (even though agentTenants cache knows it).
	crossGet := doReq(http.MethodGet, "/api/agents/"+createdB.ID, "tok-a", "", "")
	crossGet.Body.Close()
	if crossGet.StatusCode != http.StatusNotFound {
		t.Fatalf("cross-tenant GET /api/agents/:id status = %d, want 404", crossGet.StatusCode)
	}

	// tok-a cannot query tenant-b's capabilities.
	crossCaps := doReq(http.MethodGet, "/api/capabilities?tenantID=tenant-b", "tok-a", "", "")
	crossCaps.Body.Close()
	if crossCaps.StatusCode != http.StatusForbidden {
		t.Fatalf("cross-tenant GET /api/capabilities status = %d, want 403", crossCaps.StatusCode)
	}

	// tok-a own capabilities succeeds.
	ownCaps := doReq(http.MethodGet, "/api/capabilities", "tok-a", "", "")
	ownCaps.Body.Close()
	if ownCaps.StatusCode != http.StatusOK {
		t.Fatalf("own GET /api/capabilities status = %d, want 200", ownCaps.StatusCode)
	}

	// tok-admin sees both tenants' agents.
	listAll := doReq(http.MethodGet, "/api/agents", "tok-admin", "", "")
	var agentsAll []webproto.SessionSummary
	_ = json.NewDecoder(listAll.Body).Decode(&agentsAll)
	listAll.Body.Close()
	if listAll.StatusCode != http.StatusOK || len(agentsAll) != 2 {
		t.Fatalf("admin list = %d len=%d, want 2", listAll.StatusCode, len(agentsAll))
	}
}

func TestWebCollectAgentsErrorPropagation(t *testing.T) {
	buses := bus.NewManager()
	defer buses.Close()
	tb := buses.Bus("broken-tenant")
	unsubList, err := bus.Subscribe(context.Background(), tb, string(rpc.EventSessionList), func(ctx context.Context, e bus.Event[webproto.SessionListRequest]) error {
		return rpc.ReplyErr(ctx, tb, e.CorrelationID, http.StatusBadGateway, "worker unreachable")
	})
	if err != nil {
		t.Fatalf("bus.Subscribe: %v", err)
	}
	defer unsubList()

	srv := httptest.NewServer(New(buses, WithInsecureNoAuth()).Routes())
	defer srv.Close()
	client := &http.Client{Timeout: 5 * time.Second}

	resp, err := client.Get(srv.URL + "/api/agents")
	if err != nil {
		t.Fatalf("GET /api/agents: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("GET /api/agents when all tenants fail = %d, want 502", resp.StatusCode)
	}

	uiResp, err := client.Get(srv.URL + "/ui/agents")
	if err != nil {
		t.Fatalf("GET /ui/agents: %v", err)
	}
	uiResp.Body.Close()
	if uiResp.StatusCode != http.StatusBadGateway {
		t.Fatalf("GET /ui/agents when all tenants fail = %d, want 502", uiResp.StatusCode)
	}
}

func TestWebRenderInspectorSurfacesErrorsAndInvalidRoutineInterval(t *testing.T) {
	buses := bus.NewManager()
	defer buses.Close()
	tb := buses.Bus("t-err")
	unsubGet, err := bus.Subscribe(context.Background(), tb, string(rpc.EventSessionGet), func(ctx context.Context, e bus.Event[webproto.SessionGetRequest]) error {
		if e.Payload.ID == "agt-boom" {
			return rpc.ReplyErr(ctx, tb, e.CorrelationID, http.StatusInternalServerError, "backend exploded")
		}
		return rpc.ReplyErr(ctx, tb, e.CorrelationID, http.StatusNotFound, "unknown agent")
	})
	if err != nil {
		t.Fatalf("bus.Subscribe: %v", err)
	}
	defer unsubGet()

	webSrv := New(buses, WithInsecureNoAuth())
	webSrv.rememberTenant("agt-boom", "t-err")
	webSrv.rememberTenant("agt-gone", "t-err")
	srv := httptest.NewServer(webSrv.Routes())
	defer srv.Close()
	client := &http.Client{Timeout: 5 * time.Second}

	// 500 from worker must surface as 500, NOT inspector_empty 200.
	boomResp, err := client.Get(srv.URL + "/ui/agents/agt-boom/inspector")
	if err != nil {
		t.Fatalf("GET inspector boom: %v", err)
	}
	boomBody, _ := io.ReadAll(boomResp.Body)
	boomResp.Body.Close()
	if boomResp.StatusCode != http.StatusInternalServerError || !strings.Contains(string(boomBody), "backend exploded") {
		t.Fatalf("inspector 500 = (%d, %q), want 500 backend exploded", boomResp.StatusCode, string(boomBody))
	}

	// 404 renders inspector_empty.
	goneResp, err := client.Get(srv.URL + "/ui/agents/agt-gone/inspector")
	if err != nil {
		t.Fatalf("GET inspector gone: %v", err)
	}
	goneBody, _ := io.ReadAll(goneResp.Body)
	goneResp.Body.Close()
	if goneResp.StatusCode != http.StatusOK || !strings.Contains(string(goneBody), "New Bot's screen") {
		t.Fatalf("inspector 404 = (%d, %q), want 200 inspector_empty", goneResp.StatusCode, string(goneBody))
	}

	// Non-numeric intervalSec on POST /ui/agents/:id/routines returns 400.
	badRtn, err := client.PostForm(srv.URL+"/ui/agents/agt-boom/routines", url.Values{
		"title":       {"Daily"},
		"prompt":      {"check"},
		"intervalSec": {"not-a-number"},
	})
	if err != nil {
		t.Fatalf("POST ui routine bad interval: %v", err)
	}
	badRtn.Body.Close()
	if badRtn.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid intervalSec status = %d, want 400", badRtn.StatusCode)
	}
}

func TestWebPanicRecoveryLogsPanicAndStack(t *testing.T) {
	var logBuf syncBuffer
	logs.Init(logs.WithOutput(&logBuf), logs.WithLevel(zapcore.DebugLevel), logs.WithJSON())
	t.Cleanup(func() { logs.Init(logs.WithOutput(io.Discard)) })

	spanExp := tracetest.NewInMemoryExporter()
	shutdown, _, err := otelinit.Init(context.Background(), otelinit.Config{
		ServiceName:   "anyagent-panic-test",
		TraceExporter: spanExp,
	})
	if err != nil {
		t.Fatalf("telemetry.Init: %v", err)
	}
	t.Cleanup(func() {
		_ = shutdown(context.Background())
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
	})

	buses := bus.NewManager()
	defer buses.Close()
	srv := New(buses, WithInsecureNoAuth())
	srv.Routes().GET("/boom-test", func(*gin.Context) {
		panic("boom-detail-42")
	})
	httpSrv := httptest.NewServer(srv.Routes())
	defer httpSrv.Close()

	resp, err := http.Get(httpSrv.URL + "/boom-test")
	if err != nil || resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("GET /boom-test = %v, %v", resp, err)
	}
	resp.Body.Close()

	logged := logBuf.String()
	if !strings.Contains(logged, "boom-detail-42") || !strings.Contains(logged, `"stack"`) {
		t.Fatalf("panic recovery log missing panic value or stack trace:\n%s", logged)
	}

	var recordedErr bool
	for _, sp := range spanExp.GetSpans() {
		if sp.Name == "GET /boom-test" && sp.Status.Code == codes.Error && len(sp.Events) > 0 {
			for _, ev := range sp.Events {
				if ev.Name == "exception" {
					recordedErr = true
				}
			}
		}
	}
	if !recordedErr {
		t.Fatalf("expected span.RecordError exception event on recovered panic")
	}
}
