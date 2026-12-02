package web

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func TestTokenAuthenticatorAndStaticAdminToken(t *testing.T) {
	auth := NewTokenAuthenticator(map[string]string{
		" tok-a ":   " tenant-a ",
		"tok-admin": TenantWildcard,
		"":          "ignored",
		"blank":     "   ",
	})

	cases := []struct {
		name       string
		authHeader string
		tenantHdr  string
		wantErr    bool
		wantCaller Caller
	}{
		{"missing header", "", "", true, Caller{}},
		{"wrong scheme", "Basic abc", "", true, Caller{}},
		{"empty bearer", "Bearer   ", "", true, Caller{}},
		{"wrong token", "Bearer nope", "", true, Caller{}},
		{"blank tenant entry ignored", "Bearer blank", "", true, Caller{}},
		{"single tenant token", "Bearer tok-a", "", false, Caller{Subject: "token", TenantID: "tenant-a"}},
		{"admin wildcard all tenants", "Bearer tok-admin", "", false, Caller{Subject: "admin-token", AllTenants: true}},
		{"admin wildcard scoped header", "Bearer tok-admin", "tenant-z", false, Caller{Subject: "admin-token", TenantID: "tenant-z"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/agents", nil)
			if tc.authHeader != "" {
				req.Header.Set("Authorization", tc.authHeader)
			}
			if tc.tenantHdr != "" {
				req.Header.Set(bus.HeaderTenantID, tc.tenantHdr)
			}
			got, err := auth(req)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr=%v", err, tc.wantErr)
			}
			if !tc.wantErr && got != tc.wantCaller {
				t.Fatalf("caller = %+v, want %+v", got, tc.wantCaller)
			}
		})
	}

	// WithStaticAdminToken covers single admin secret and fails closed on empty token.
	buses := bus.NewManager()
	defer buses.Close()
	staticSrv := httptest.NewServer(New(buses, WithStaticAdminToken("static-admin-secret")).Routes())
	defer staticSrv.Close()

	client := &http.Client{Timeout: 5 * time.Second}
	req, _ := http.NewRequest(http.MethodGet, staticSrv.URL+"/api/agents", nil)
	req.Header.Set("Authorization", "Bearer static-admin-secret")
	req.Header.Set(bus.HeaderTenantID, "tenant-static")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("static admin request: %v", err)
	}
	expectStatus(t, resp, http.StatusOK)

	emptySrv := httptest.NewServer(New(buses, WithStaticAdminToken("")).Routes())
	defer emptySrv.Close()
	emptyResp, err := client.Get(emptySrv.URL + "/api/agents")
	if err != nil {
		t.Fatalf("empty static token request: %v", err)
	}
	expectStatus(t, emptyResp, http.StatusUnauthorized)
}

func TestAuthMiddlewareAuditLogsAndTenantValidation(t *testing.T) {
	var logBuf syncBuffer
	logs.Init(logs.WithOutput(&logBuf), logs.WithLevel(zapcore.DebugLevel), logs.WithJSON())
	t.Cleanup(func() { logs.Init(logs.WithOutput(io.Discard)) })

	buses := bus.NewManager()
	defer buses.Close()

	// Fail-closed server audit-logs unconfigured auth rejection.
	closedSrv := httptest.NewServer(New(buses).Routes())
	defer closedSrv.Close()
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(closedSrv.URL + "/api/agents")
	if err != nil {
		t.Fatalf("fail-closed GET: %v", err)
	}
	expectStatus(t, resp, http.StatusUnauthorized)

	// Insecure dev server logs warning at startup and still validates X-Anyagent-Tenant.
	devSrv := httptest.NewServer(New(buses, WithInsecureNoAuth()).Routes())
	defer devSrv.Close()
	badHdrReq, _ := http.NewRequest(http.MethodGet, devSrv.URL+"/api/agents", nil)
	badHdrReq.Header.Set(bus.HeaderTenantID, "../escape")
	badHdrResp, err := client.Do(badHdrReq)
	if err != nil {
		t.Fatalf("insecure invalid header: %v", err)
	}
	expectStatus(t, badHdrResp, http.StatusBadRequest)

	// Token-authenticated server: 401/403/admin audit logs + invalid tenant IDs -> 400.
	const rawSecret = "SUPER_SECRET_RAW_BEARER_999"
	authSrv := httptest.NewServer(New(buses, WithTokenTenants(map[string]string{
		"tok-a":   "tenant-a",
		rawSecret: TenantWildcard,
	})).Routes())
	defer authSrv.Close()

	do := func(method, path, tok, tenantHdr, contentType, body string) *http.Response {
		t.Helper()
		var r io.Reader
		if body != "" {
			r = strings.NewReader(body)
		}
		req, err := http.NewRequest(method, authSrv.URL+path, r)
		if err != nil {
			t.Fatalf("new req: %v", err)
		}
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		if tenantHdr != "" {
			req.Header.Set(bus.HeaderTenantID, tenantHdr)
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return res
	}

	// Wrong token -> 401 without logging raw token.
	expectStatus(t, do(http.MethodGet, "/api/agents", "WRONG_SECRET_DO_NOT_LOG", "", "", ""), http.StatusUnauthorized)
	// Mismatched header -> 403.
	expectStatus(t, do(http.MethodGet, "/api/agents", "tok-a", "tenant-b", "", ""), http.StatusForbidden)
	// Admin wildcard request -> 200 and audit-logged.
	expectStatus(t, do(http.MethodGet, "/api/agents", rawSecret, "", "", ""), http.StatusOK)

	// Invalid tenant IDs rejected with 400 across header, JSON body, query, and UI form.
	for _, bad := range []string{"../escape", "a/b", `a\b`} {
		expectStatus(t, do(http.MethodGet, "/api/agents", rawSecret, bad, "", ""), http.StatusBadRequest)
		expectStatus(t, do(http.MethodGet, "/api/agents", "tok-a", bad, "", ""), http.StatusBadRequest)
		expectStatus(t, do(http.MethodPost, "/api/agents", rawSecret, "", "application/json", `{"tenantID":`+mustJSON(t, bad)+`,"adapter":"openai","model":"m"}`), http.StatusBadRequest)
		expectStatus(t, do(http.MethodGet, "/api/capabilities?tenantID="+url.QueryEscape(bad), rawSecret, "", "", ""), http.StatusBadRequest)
		expectStatus(t, do(http.MethodGet, "/ui/capabilities?tenantID="+url.QueryEscape(bad), rawSecret, "", "", ""), http.StatusBadRequest)
		form := url.Values{"tenantID": {bad}, "adapter": {"openai"}, "model": {"m"}}.Encode()
		expectStatus(t, do(http.MethodPost, "/ui/agents", rawSecret, "", "application/x-www-form-urlencoded", form), http.StatusBadRequest)
	}

	logged := logBuf.String()
	for _, secret := range []string{rawSecret, "WRONG_SECRET_DO_NOT_LOG"} {
		if strings.Contains(logged, secret) {
			t.Fatalf("audit logs leaked raw token %q:\n%s", secret, logged)
		}
	}
	for _, want := range []string{
		"web: insecure no-auth mode enabled",
		"web: auth rejected",
		"auth_not_configured",
		"invalid_bearer_token",
		"web: auth forbidden",
		"tenant_mismatch",
		"web: admin request authorized",
		"admin-token",
	} {
		if !strings.Contains(logged, want) {
			t.Fatalf("audit logs missing %q:\n%s", want, logged)
		}
	}
}

func TestMiddlewareBodyLimitAndPerTenantRateLimit(t *testing.T) {
	buses := bus.NewManager()
	defer buses.Close()
	srv := httptest.NewServer(New(buses,
		WithInsecureNoAuth(),
		WithMaxBodyBytes(64),
		WithRateLimit(1, 1),
	).Routes())
	defer srv.Close()
	client := &http.Client{Timeout: 5 * time.Second}

	// Oversized request rejected with 413.
	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/api/agents", strings.NewReader(strings.Repeat("a", 128)))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("oversized POST: %v", err)
	}
	expectStatus(t, resp, http.StatusRequestEntityTooLarge)

	// Per-tenant rate limiting: tenant-one exhausts burst while tenant-two still succeeds.
	getTenant := func(tid string) *http.Response {
		r, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/agents", nil)
		r.Header.Set(bus.HeaderTenantID, tid)
		res, err := client.Do(r)
		if err != nil {
			t.Fatalf("GET %s: %v", tid, err)
		}
		return res
	}
	expectStatus(t, getTenant("tenant-one"), http.StatusOK)
	rlResp := getTenant("tenant-one")
	if rlResp.Header.Get("Retry-After") != "1" {
		t.Errorf("Retry-After = %q, want 1", rlResp.Header.Get("Retry-After"))
	}
	expectStatus(t, rlResp, http.StatusTooManyRequests)
	expectStatus(t, getTenant("tenant-two"), http.StatusOK)
}

func TestResolveTenantPropagatesBusErrorsAndUIPatchStatus(t *testing.T) {
	buses := bus.NewManager()
	defer buses.Close()

	// Tenant whose worker returns 502 on SessionGet probes.
	brokenBus := buses.Bus("broken-tenant")
	unsub, err := bus.Subscribe(context.Background(), brokenBus, string(rpc.EventSessionGet), func(ctx context.Context, e bus.Event[webproto.SessionGetRequest]) error {
		return rpc.ReplyErr(ctx, brokenBus, e.CorrelationID, http.StatusBadGateway, "worker down")
	})
	if err != nil {
		t.Fatalf("bus.Subscribe: %v", err)
	}
	defer unsub()

	srv := httptest.NewServer(New(buses, WithInsecureNoAuth()).Routes())
	defer srv.Close()
	client := &http.Client{Timeout: 5 * time.Second}

	// Bus probe 502 must propagate as 502 (not masked as 404 or 200).
	resp, err := client.Get(srv.URL + "/api/agents/agt-1")
	if err != nil {
		t.Fatalf("GET /api/agents/agt-1: %v", err)
	}
	expectStatus(t, resp, http.StatusBadGateway)

	patchReq, _ := http.NewRequest(http.MethodPatch, srv.URL+"/ui/agents/agt-1", strings.NewReader("approvalMode=yolo"))
	patchReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	patchResp, err := client.Do(patchReq)
	if err != nil {
		t.Fatalf("PATCH /ui/agents/agt-1: %v", err)
	}
	expectStatus(t, patchResp, http.StatusBadGateway)

	inspResp, err := client.Get(srv.URL + "/ui/agents/agt-1/inspector")
	if err != nil {
		t.Fatalf("GET inspector on broken bus: %v", err)
	}
	expectStatus(t, inspResp, http.StatusBadGateway)

	// Genuinely missing agent: uiPatchAgent returns 404 (not HTTP 200),
	// while uiInspector renders inspector_empty (200).
	cleanBuses := bus.NewManager()
	defer cleanBuses.Close()
	cleanSrv := httptest.NewServer(New(cleanBuses, WithInsecureNoAuth()).Routes())
	defer cleanSrv.Close()

	missPatch, _ := http.NewRequest(http.MethodPatch, cleanSrv.URL+"/ui/agents/missing-id", strings.NewReader("approvalMode=yolo"))
	missPatch.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	missResp, err := client.Do(missPatch)
	if err != nil {
		t.Fatalf("PATCH missing ui agent: %v", err)
	}
	expectStatus(t, missResp, http.StatusNotFound)

	missInsp, err := client.Get(cleanSrv.URL + "/ui/agents/missing-id/inspector")
	if err != nil {
		t.Fatalf("GET missing ui inspector: %v", err)
	}
	body, _ := io.ReadAll(missInsp.Body)
	missInsp.Body.Close()
	if missInsp.StatusCode != http.StatusOK || !strings.Contains(string(body), "New Bot's screen") {
		t.Fatalf("missing inspector = (%d, %q), want 200 inspector_empty", missInsp.StatusCode, string(body))
	}

	// Closed bus subscription in streamBusRun surfaces an error rather than swallowing it.
	closedBuses := bus.NewManager()
	webSrv := New(closedBuses, WithInsecureNoAuth())
	webSrv.rememberTenant("agt-closed", "closed-tenant")
	_ = closedBuses.Close()
	closedHTTP := httptest.NewServer(webSrv.Routes())
	defer closedHTTP.Close()
	runResp := postJSON(t, client, closedHTTP.URL+"/api/agents/agt-closed/runs", map[string]string{"input": "hi"})
	expectStatus(t, runResp, http.StatusServiceUnavailable)
}

// TestUITemplateContractMatchesAppJS renders real Go templates from frontend/templates/
// and verifies every DOM ID, class, and data-* hook queried by frontend/static/app.js.
func TestUITemplateContractMatchesAppJS(t *testing.T) {
	render := func(name string, data any) string {
		t.Helper()
		var buf bytes.Buffer
		if err := uiTemplates.ExecuteTemplate(&buf, name, data); err != nil {
			t.Fatalf("ExecuteTemplate(%q): %v", name, err)
		}
		return buf.String()
	}

	indexHTML := render("index.html", nil)
	for _, hook := range []string{
		`id="app-shell"`, `id="agent-list"`, `id="active-agent-input"`, `id="chat-thread"`,
		`id="composer-form"`, `id="composer-input"`, `id="btn-auth-token"`, `id="auth-token-label"`,
		`id="btn-tenant"`, `id="tenant-label"`, `id="inspector-body"`, `id="create-agent-dialog"`,
		`id="routine-dialog"`, `id="plugins-dialog"`,
	} {
		if !strings.Contains(indexHTML, hook) {
			t.Errorf("index.html missing hook %s", hook)
		}
	}

	agentListHTML := render("agent_list", uiAgentListData{
		ActiveID: "a1",
		Agents: []uiAgentItem{{
			SessionSummary: webproto.SessionSummary{
				ID: "a1", TenantID: "default", Adapter: "openai", Model: "gpt-4o", ApprovalMode: webproto.ApprovalYolo, Workspace: "/ws",
			},
			DisplayName: "Bot", Preview: "openai · gpt-4o", TimeLabel: "default", AvatarVariant: 1,
		}},
	})
	for _, hook := range []string{
		`class="agent-item is-active"`, `data-agent-id="a1"`, `data-agent-name="Bot"`,
		`data-agent-meta="openai · gpt-4o"`, `data-agent-workspace="/ws"`, `data-avatar-variant="1"`, `data-avatar-render="1"`,
	} {
		if !strings.Contains(agentListHTML, hook) {
			t.Errorf("agent_list missing hook %s", hook)
		}
	}

	inspectorHTML := render("inspector_detail", uiInspectorData{
		Detail: webproto.SessionDetail{
			ID: "a1", TenantID: "default", Adapter: "openai", Model: "gpt-4o", ApprovalMode: webproto.ApprovalAsk,
			PendingApprovals: []webproto.ApprovalRequest{{CallID: "c1", Name: "bash", Permission: webproto.PermExec}},
		},
		DisplayName: "Bot",
		Routines: uiRoutinesData{
			AgentID:  "a1",
			Routines: []webproto.Routine{{ID: "r1", Title: "Ping", Prompt: "ping"}},
		},
	})
	for _, hook := range []string{
		`id="screen-status-pill"`, `id="inspector-settings"`, `id="routines-container"`,
		`data-approval-call="c1"`, `data-run-routine="r1"`, `data-routine-prompt="ping"`, `data-open-routine`,
	} {
		if !strings.Contains(inspectorHTML, hook) {
			t.Errorf("inspector_detail missing hook %s", hook)
		}
	}
}
