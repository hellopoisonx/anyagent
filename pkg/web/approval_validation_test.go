package web

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestApprovalCancelDropsPendingOverHTTP(t *testing.T) {
	env := newApprovalEnv(t, "ask",
		callTurn("call_1", "read", map[string]any{"path": "go.mod"}),
		textTurn("recovered"),
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := env.startRunWith(ctx, "read go.mod")

	events.expect(t, "tool_call")
	events.expect(t, "approval_required")
	if pending := env.pending(); len(pending) != 1 {
		t.Fatalf("pending approvals = %+v, want call_1", pending)
	}

	cancel()
	deadline := time.Now().Add(5 * time.Second)
	for len(env.pending()) != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if pending := env.pending(); len(pending) != 0 {
		t.Fatalf("approval outlived the canceled run: %+v", pending)
	}
	expectStatus(t, requestJSON(t, env.client, http.MethodPost, env.approvalsURL()+"/call_1", map[string]any{"approved": true}), http.StatusNotFound)

	events = env.startRunEventually("read it again")
	if done := events.expect(t, "done"); done["output"] != "recovered" {
		t.Errorf("done = %v", done)
	}
}

func TestApprovalEndpointsValidation(t *testing.T) {
	env := newApprovalEnv(t, "", textTurn("unused"))
	if env.mode != "yolo" {
		t.Errorf("default approvalMode = %q, want yolo", env.mode)
	}
	if pending := env.pending(); len(pending) != 0 {
		t.Errorf("a fresh session has pending approvals: %+v", pending)
	}
	if done := env.startRun("just answer").expect(t, "done"); done["output"] != "unused" {
		t.Errorf("done = %v", done)
	}

	var updated struct {
		ApprovalMode string `json:"approvalMode"`
	}
	resp := requestJSON(t, env.client, http.MethodPatch, env.agentURL(), map[string]string{"approvalMode": "read only"})
	decodeJSON(t, resp, &updated)
	if resp.StatusCode != http.StatusOK || updated.ApprovalMode != "read_only" {
		t.Errorf("PATCH = %d %+v, want the canonical read_only", resp.StatusCode, updated)
	}
	var detail struct {
		ApprovalMode string `json:"approvalMode"`
	}
	decodeJSON(t, requestJSON(t, env.client, http.MethodGet, env.agentURL(), nil), &detail)
	if detail.ApprovalMode != "read_only" {
		t.Errorf("detail approvalMode = %q, want read_only", detail.ApprovalMode)
	}
	var list []struct {
		ID           string `json:"id"`
		ApprovalMode string `json:"approvalMode"`
	}
	decodeJSON(t, requestJSON(t, env.client, http.MethodGet, env.base+"/api/agents", nil), &list)
	found := false
	for _, item := range list {
		if item.ID == env.agentID {
			found = item.ApprovalMode == "read_only"
		}
	}
	if !found {
		t.Errorf("session list = %+v, want %s with approvalMode read_only", list, env.agentID)
	}

	missing := env.base + "/api/agents/missing"
	expectStatus(t, requestJSON(t, env.client, http.MethodPatch, env.agentURL(), map[string]string{"approvalMode": "bogus"}), http.StatusBadRequest)
	expectStatus(t, requestJSON(t, env.client, http.MethodPatch, env.agentURL(), map[string]any{}), http.StatusBadRequest)
	expectStatus(t, requestJSON(t, env.client, http.MethodPatch, missing, map[string]string{"approvalMode": "ask"}), http.StatusNotFound)
	expectStatus(t, requestJSON(t, env.client, http.MethodPost, env.base+"/api/agents", map[string]string{
		"adapter": "openai", "model": "gpt-test", "approvalMode": "bogus",
	}), http.StatusBadRequest)

	expectStatus(t, requestJSON(t, env.client, http.MethodPost, env.approvalsURL()+"/call_missing", map[string]any{"approved": true}), http.StatusNotFound)
	expectStatus(t, requestJSON(t, env.client, http.MethodPost, env.approvalsURL()+"/call_missing", map[string]any{}), http.StatusBadRequest)
	expectStatus(t, requestJSON(t, env.client, http.MethodGet, missing+"/approvals", nil), http.StatusNotFound)
	expectStatus(t, requestJSON(t, env.client, http.MethodPost, missing+"/approvals/call_1", map[string]any{"approved": true}), http.StatusNotFound)
}
