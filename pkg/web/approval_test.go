package web

// End-to-end coverage of tool approval over HTTP: a run parks on a tool call
// above the session's approval mode, the prompt is visible over REST while
// the SSE stream is still open, and a verdict resumes the cycle.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "anyagent/pkg/resource/builtin"
	_ "anyagent/pkg/tools/meta" // register the real meta tools (bash, write, read, …)
)

type pendingApproval struct {
	CallID     string `json:"callID"`
	Name       string `json:"name"`
	Arguments  string `json:"arguments"`
	Permission string `json:"permission"`
}

// approvalEnv is one fake provider, one server and one session.
type approvalEnv struct {
	t       *testing.T
	client  *http.Client
	base    string
	agentID string
	mode    string
	fake    *fakeProvider
}

func newApprovalEnv(t *testing.T, approvalMode string, script ...string) *approvalEnv {
	t.Helper()
	registerTestTool()
	fake := &fakeProvider{script: script}
	provider := httptest.NewServer(http.HandlerFunc(fake.handler))
	t.Cleanup(provider.Close)
	buses := newWorkerBuses(t)
	httpSrv := httptest.NewServer(New(buses, WithInsecureNoAuth()).Routes())
	t.Cleanup(httpSrv.Close)

	client := &http.Client{Timeout: 30 * time.Second}
	body := map[string]any{"adapter": "openai", "model": "gpt-test", "apiKey": "test", "baseURL": provider.URL}
	if approvalMode != "" {
		body["approvalMode"] = approvalMode
	}
	create := requestJSON(t, client, http.MethodPost, httpSrv.URL+"/api/agents", body)
	var created struct {
		ID           string `json:"id"`
		ApprovalMode string `json:"approvalMode"`
	}
	decodeJSON(t, create, &created)
	if create.StatusCode != http.StatusCreated || created.ID == "" {
		t.Fatalf("create agent: status %d (%+v)", create.StatusCode, created)
	}

	env := &approvalEnv{t: t, client: client, base: httpSrv.URL, agentID: created.ID, mode: created.ApprovalMode, fake: fake}
	t.Cleanup(func() {
		if resp, err := client.Do(env.newRequest(http.MethodDelete, env.agentURL(), nil)); err == nil {
			resp.Body.Close()
		}
	})
	return env
}

func (e *approvalEnv) newRequest(method, url string, body io.Reader) *http.Request {
	req, err := http.NewRequestWithContext(context.Background(), method, url, body)
	if err != nil {
		e.t.Fatalf("%s %s: %v", method, url, err)
	}
	return req
}

func (e *approvalEnv) agentURL() string     { return e.base + "/api/agents/" + e.agentID }
func (e *approvalEnv) runsURL() string      { return e.agentURL() + "/runs" }
func (e *approvalEnv) approvalsURL() string { return e.agentURL() + "/approvals" }

func (e *approvalEnv) runBody(input string) io.Reader {
	return strings.NewReader(`{"input":` + mustJSON(e.t, input) + `}`)
}

func (e *approvalEnv) startRun(input string) *sseReader {
	e.t.Helper()
	return e.startRunWith(context.Background(), input)
}

func (e *approvalEnv) startRunWith(ctx context.Context, input string) *sseReader {
	e.t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.runsURL(), e.runBody(input))
	if err != nil {
		e.t.Fatalf("run request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := e.client.Do(req)
	if err != nil {
		e.t.Fatalf("run: %v", err)
	}
	e.t.Cleanup(func() { resp.Body.Close() })
	if resp.StatusCode != http.StatusOK {
		e.t.Fatalf("run: status %d, want 200", resp.StatusCode)
	}
	return newSSEReader(resp)
}

func (e *approvalEnv) startRunEventually(input string) *sseReader {
	e.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, e.runsURL(), e.runBody(input))
		if err != nil {
			e.t.Fatalf("run request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := e.client.Do(req)
		if err != nil {
			e.t.Fatalf("run: %v", err)
		}
		if resp.StatusCode == http.StatusOK {
			e.t.Cleanup(func() { resp.Body.Close() })
			return newSSEReader(resp)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusConflict || time.Now().After(deadline) {
			e.t.Fatalf("run: status %d, want 200", resp.StatusCode)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (e *approvalEnv) pending() []pendingApproval {
	e.t.Helper()
	resp := requestJSON(e.t, e.client, http.MethodGet, e.approvalsURL(), nil)
	if resp.StatusCode != http.StatusOK {
		expectStatus(e.t, resp, http.StatusOK)
		return nil
	}
	var list []pendingApproval
	decodeJSON(e.t, resp, &list)
	return list
}

func (e *approvalEnv) resolve(callID string, body any) (int, map[string]any) {
	e.t.Helper()
	resp := requestJSON(e.t, e.client, http.MethodPost, e.approvalsURL()+"/"+callID, body)
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	out := map[string]any{}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			e.t.Fatalf("decode resolution for %s: %v (%s)", callID, err, raw)
		}
	}
	return resp.StatusCode, out
}

func TestApprovalPromptAndApproveOverHTTP(t *testing.T) {
	env := newApprovalEnv(t, "read only",
		callTurn("call_1", "bash", map[string]any{"command": "echo approved-run"}),
		textTurn("ran the command"),
	)
	if env.mode != "read_only" {
		t.Errorf("created approvalMode = %q, want the canonical %q", env.mode, "read_only")
	}
	events := env.startRun("run the command")

	if call := events.expect(t, "tool_call"); call["callID"] != "call_1" || call["name"] != "bash" {
		t.Fatalf("tool_call = %v", call)
	}
	prompt := events.expect(t, "approval_required")
	if prompt["callID"] != "call_1" || prompt["name"] != "bash" || prompt["permission"] != "exec" || !strings.Contains(prompt["arguments"].(string), "approved-run") {
		t.Fatalf("approval_required = %v", prompt)
	}
	if _, has := prompt["approved"]; has {
		t.Errorf("approval_required carries a verdict: %v", prompt)
	}

	if pending := env.pending(); len(pending) != 1 || pending[0].CallID != "call_1" || pending[0].Permission != "exec" || !strings.Contains(pending[0].Arguments, "approved-run") {
		t.Errorf("pending approvals = %+v, want call_1", pending)
	}
	var detail struct {
		ApprovalMode     string            `json:"approvalMode"`
		PendingApprovals []pendingApproval `json:"pendingApprovals"`
		RememberedTools  map[string]bool   `json:"rememberedTools"`
	}
	decodeJSON(t, requestJSON(t, env.client, http.MethodGet, env.agentURL(), nil), &detail)
	if detail.ApprovalMode != "read_only" || len(detail.PendingApprovals) != 1 || len(detail.RememberedTools) != 0 {
		t.Errorf("agent detail = %+v", detail)
	}
	expectStatus(t, requestJSON(t, env.client, http.MethodPost, env.runsURL(), map[string]string{"input": "overlap"}), http.StatusConflict)

	status, res := env.resolve("call_1", map[string]any{"approved": true})
	if status != http.StatusOK || res["approved"] != true || res["callID"] != "call_1" || res["name"] != "bash" {
		t.Fatalf("resolve = %d %v", status, res)
	}
	if verdict := events.expect(t, "approval_resolved"); verdict["approved"] != true || verdict["callID"] != "call_1" || verdict["remember"] != nil {
		t.Errorf("approval_resolved = %v, want a one-off approval of call_1", verdict)
	}
	if result := events.expect(t, "tool_result"); !strings.Contains(result["output"].(string), "approved-run") {
		t.Errorf("tool_result = %v, want the command output", result)
	}
	if done := events.expect(t, "done"); done["output"] != "ran the command" {
		t.Errorf("done = %v", done)
	}

	if pending := env.pending(); len(pending) != 0 {
		t.Errorf("approvals still pending after the run: %+v", pending)
	}
	expectStatus(t, requestJSON(t, env.client, http.MethodPost, env.approvalsURL()+"/call_1", map[string]any{"approved": true}), http.StatusNotFound)
	bodies := env.fake.requestBodies()
	if len(bodies) != 2 || !strings.Contains(bodies[1], "approved-run") {
		t.Errorf("turn-2 request lacks the tool output (%d requests)", len(bodies))
	}
}

func TestApprovalDenyOverHTTP(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "ran")
	env := newApprovalEnv(t, "write",
		callTurn("call_1", "bash", map[string]any{"command": "touch " + marker}),
		textTurn("understood"),
	)
	events := env.startRun("create the marker")

	events.expect(t, "tool_call")
	if prompt := events.expect(t, "approval_required"); prompt["permission"] != "exec" {
		t.Fatalf("approval_required = %v, want the exec tier under the write mode", prompt)
	}
	status, res := env.resolve("call_1", map[string]any{"approved": false, "reason": "not in this project"})
	if status != http.StatusOK || res["approved"] != false || res["reason"] != "not in this project" {
		t.Fatalf("resolve = %d %v", status, res)
	}
	if verdict := events.expect(t, "approval_resolved"); verdict["approved"] != false {
		t.Errorf("approval_resolved = %v, want approved=false on the wire", verdict)
	}
	result := events.expect(t, "tool_result")
	if out, _ := result["output"].(string); !strings.HasPrefix(out, "error:") || !strings.Contains(out, "not in this project") {
		t.Errorf("tool_result = %v, want the denial reason for the model", result)
	}
	if done := events.expect(t, "done"); done["output"] != "understood" {
		t.Errorf("done = %v, want the cycle to continue after a denial", done)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("denied command ran: marker %s exists (err %v)", marker, err)
	}
	if bodies := env.fake.requestBodies(); len(bodies) != 2 || !strings.Contains(bodies[1], "not in this project") {
		t.Errorf("turn-2 request lacks the denial (%d requests)", len(bodies))
	}
}

func TestApprovalAskRemembersOverHTTP(t *testing.T) {
	dir := t.TempDir()
	first, second := filepath.Join(dir, "one.txt"), filepath.Join(dir, "two.txt")
	env := newApprovalEnv(t, "ask",
		callTurn("call_1", "write", map[string]any{"path": first, "content": "one"}),
		callTurn("call_2", "write", map[string]any{"path": second, "content": "two"}),
		textTurn("both written"),
	)
	events := env.startRun("write two notes")

	events.expect(t, "tool_call")
	if prompt := events.expect(t, "approval_required"); prompt["callID"] != "call_1" || prompt["permission"] != "write" {
		t.Fatalf("approval_required = %v, want the first write", prompt)
	}
	status, res := env.resolve("call_1", map[string]any{"approved": true, "remember": true})
	if status != http.StatusOK || res["remember"] != true {
		t.Fatalf("resolve = %d %v", status, res)
	}
	if verdict := events.expect(t, "approval_resolved"); verdict["approved"] != true || verdict["remember"] != true {
		t.Errorf("approval_resolved = %v, want a remembered approval", verdict)
	}
	events.expect(t, "tool_result")

	if call := events.expect(t, "tool_call"); call["callID"] != "call_2" {
		t.Fatalf("tool_call = %v, want call_2", call)
	}
	if result := events.expect(t, "tool_result"); !strings.Contains(result["output"].(string), "wrote") {
		t.Errorf("tool_result = %v, want the second write to run", result)
	}
	if done := events.expect(t, "done"); done["output"] != "both written" {
		t.Errorf("done = %v", done)
	}
	for path, want := range map[string]string{first: "one", second: "two"} {
		if got, err := os.ReadFile(path); err != nil || string(got) != want {
			t.Errorf("%s = %q, %v; want %q", path, got, err, want)
		}
	}
	var detail struct {
		RememberedTools map[string]bool `json:"rememberedTools"`
	}
	decodeJSON(t, requestJSON(t, env.client, http.MethodGet, env.agentURL(), nil), &detail)
	if len(detail.RememberedTools) != 1 || !detail.RememberedTools["write"] {
		t.Errorf("rememberedTools = %v, want write approved", detail.RememberedTools)
	}
}

func TestApprovalGatesAsyncCallOverHTTP(t *testing.T) {
	env := newApprovalEnv(t, "write",
		callTurn("call_1", "bash", map[string]any{"command": "echo bg-run", "async": true}),
		textTurn("waiting"),
		textTurn("bg: ", "bg-run"),
	)
	events := env.startRun("defer the command")

	events.expect(t, "tool_call")
	events.expect(t, "approval_required")
	if status, _ := env.resolve("call_1", map[string]any{"approved": true}); status != http.StatusOK {
		t.Fatalf("resolve: status %d, want 200", status)
	}
	events.expect(t, "approval_resolved")
	result := events.expect(t, "tool_result")
	if out, _ := result["output"].(string); strings.HasPrefix(out, "error:") || !strings.Contains(out, "async invocation") {
		t.Errorf("tool_result = %q, want the async placeholder once approved", out)
	}
	events.drain(t)
}
