package web

// End-to-end tests over scripted fake Responses APIs (via pkg/ai/aitest):
// HTTP create -> run (SSE) -> loop turn -> tool dispatch -> final answer,
// async tool completion turns, single-run busy guard, and routine JSON CRUD.

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"anyagent/pkg/webproto"
)

func TestFullCycleOverHTTP(t *testing.T) {
	registerTestTool()

	fake := &fakeProvider{script: []string{toolTurn(), textTurn("All done: ", "echo worked.")}}
	provider := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer provider.Close()

	buses := newWorkerBuses(t)
	srv := New(buses, WithInsecureNoAuth())
	httpSrv := httptest.NewServer(srv.Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 30 * time.Second}

	// Create the session over HTTP; response must match webproto.SessionSummary.
	create := postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{
		"adapter": "openai", "model": "gpt-test", "apiKey": "test", "baseURL": provider.URL,
	})
	if create.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(create.Body)
		t.Fatalf("create agent: status %d body %s", create.StatusCode, body)
	}
	var created webproto.SessionSummary
	decodeJSON(t, create, &created)
	if created.ID == "" || created.Adapter != "openai" || created.Model != "gpt-test" || created.TenantID != "default" {
		t.Fatalf("create agent summary = %+v, want full SessionSummary", created)
	}

	// Detail endpoint reflects the session.
	detail, err := client.Get(httpSrv.URL + "/api/agents/" + created.ID)
	if err != nil || detail.StatusCode != http.StatusOK {
		t.Fatalf("get agent: status %v err %v", detail, err)
	}
	detail.Body.Close()

	// Run one full cycle as SSE.
	run := postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/runs", map[string]string{
		"input": "say hi through the echo tool",
	})
	if run.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(run.Body)
		t.Fatalf("run: status %d body %s", run.StatusCode, body)
	}
	events := sseEvents(t, run)
	run.Body.Close()

	turns, kinds := 0, map[string]int{}
	var deltas, toolResults []string
	var doneOutput string
	for _, e := range events {
		typ, _ := e["type"].(string)
		kinds[typ]++
		switch typ {
		case "turn":
			turns++
		case "text":
			deltas = append(deltas, e["delta"].(string))
		case "tool_call":
			if e["name"] != "echo" || e["callID"] != "call_1" {
				t.Fatalf("tool_call event mismatch: %v", e)
			}
		case "tool_result":
			toolResults = append(toolResults, e["output"].(string))
		case "done":
			doneOutput, _ = e["output"].(string)
		case "error":
			t.Fatalf("stream reported error: %v", e)
		}
	}
	if turns != 2 {
		t.Errorf("want 2 turns, got %d (%v)", turns, kinds)
	}
	if got := strings.Join(deltas, ""); got != "All done: echo worked." {
		t.Errorf("text deltas = %q", got)
	}
	if len(toolResults) != 1 || toolResults[0] != "Hello from echo tool." {
		t.Errorf("tool results = %v", toolResults)
	}
	if doneOutput != "All done: echo worked." {
		t.Errorf("done output = %q", doneOutput)
	}
	if kinds["reasoning"] == 0 {
		t.Errorf("no reasoning deltas in %v", kinds)
	}

	bodies := fake.requestBodies()
	if len(bodies) != 2 {
		t.Fatalf("provider got %d requests, want 2", len(bodies))
	}
	for _, want := range []struct {
		where int
		sub   string
	}{
		{0, `"name":"echo"`},
		{0, "say hi through the echo tool"},
		{1, `"type":"function_call"`},
		{1, "function_call_output"},
		{1, "Hello from echo tool."},
		{1, "say hi through the echo tool"},
	} {
		if !strings.Contains(bodies[want.where], want.sub) {
			t.Errorf("request %d body missing %q", want.where, want.sub)
		}
	}
}

func TestAsyncResultDrivesExtraTurnOverHTTP(t *testing.T) {
	registerTestTool()

	fake := &fakeProvider{script: []string{
		asyncToolTurn(),
		textTurn("waiting"),
		textTurn("files: ", "slow payload"),
	}}
	provider := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer provider.Close()

	buses := newWorkerBuses(t)
	srv := New(buses, WithInsecureNoAuth())
	httpSrv := httptest.NewServer(srv.Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 30 * time.Second}

	create := postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{
		"adapter": "openai", "model": "gpt-test", "apiKey": "test", "baseURL": provider.URL,
	})
	if create.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(create.Body)
		t.Fatalf("create agent: status %d body %s", create.StatusCode, body)
	}
	var created webproto.SessionSummary
	decodeJSON(t, create, &created)

	run := postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/runs", map[string]string{
		"input": "find it asynchronously",
	})
	if run.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(run.Body)
		t.Fatalf("run: status %d body %s", run.StatusCode, body)
	}
	events := sseEvents(t, run)
	run.Body.Close()

	turns := 0
	var doneOutput string
	var toolResults []string
	for _, e := range events {
		switch e["type"] {
		case "turn":
			turns++
		case "tool_result":
			toolResults = append(toolResults, e["output"].(string))
		case "done":
			doneOutput, _ = e["output"].(string)
		case "error":
			t.Fatalf("stream reported error: %v", e)
		}
	}
	if turns != 3 {
		t.Errorf("want 3 turns, got %d", turns)
	}
	if len(toolResults) != 1 || !strings.Contains(toolResults[0], "async invocation") {
		t.Errorf("tool results = %v, want the async placeholder", toolResults)
	}
	if doneOutput != "files: slow payload" {
		t.Errorf("done output = %q", doneOutput)
	}

	bodies := fake.requestBodies()
	if len(bodies) != 3 {
		t.Fatalf("provider got %d requests, want 3", len(bodies))
	}
	if strings.Contains(bodies[1], "async tool result arrived") {
		t.Errorf("turn-2 request leaked the held-back completion:\n%s", bodies[1])
	}
	if !strings.Contains(bodies[1], "async invocation") {
		t.Errorf("turn-2 request lacks the placeholder tool result:\n%s", bodies[1])
	}
	if !strings.Contains(bodies[1], "current_turn: 2") {
		t.Errorf("turn-2 request lacks the status reminder:\n%s", bodies[1])
	}
	if !strings.Contains(bodies[1], "remain_tool_call_turn: 7") {
		t.Errorf("turn-2 request lacks the remaining-turns reminder:\n%s", bodies[1])
	}
	if !strings.Contains(bodies[1], "pending_async_tool_calls: [inv_") {
		t.Errorf("turn-2 request lacks the pending async invocation:\n%s", bodies[1])
	}
	notifyAt := strings.Index(bodies[2], "async tool result arrived")
	if notifyAt < 0 {
		t.Fatalf("turn-3 request lacks the async result notification:\n%s", bodies[2])
	}
	if !strings.Contains(bodies[2], `"role":"user"`) || !strings.Contains(bodies[2], "slow payload") {
		t.Errorf("turn-3 request lacks the user-carried result:\n%s", bodies[2])
	}
	if at := strings.Index(bodies[2], "waiting"); at < 0 || at > notifyAt {
		t.Errorf("turn-3 request: assistant message must precede the notification:\n%s", bodies[2])
	}
	statusAt := strings.Index(bodies[2], "current_turn: 3")
	if statusAt < 0 || statusAt < notifyAt {
		t.Errorf("turn-3 request: status reminder must follow the notification:\n%s", bodies[2])
	}
	if !strings.Contains(bodies[2], "pending_async_tool_calls: []") {
		t.Errorf("turn-3 request: pending list must be empty after delivery:\n%s", bodies[2])
	}
}

func TestRunBusyConflict(t *testing.T) {
	registerTestTool()

	fake := &fakeProvider{
		script:  []string{toolTurn(), textTurn("gate open")},
		gateIdx: 1,
		gate:    make(chan struct{}),
		hit:     make(chan struct{}),
	}
	provider := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer provider.Close()

	buses := newWorkerBuses(t)
	srv := New(buses, WithInsecureNoAuth())
	httpSrv := httptest.NewServer(srv.Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 30 * time.Second}

	create := postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{
		"adapter": "openai", "model": "gpt-test", "apiKey": "test", "baseURL": provider.URL,
	})
	var created webproto.SessionSummary
	decodeJSON(t, create, &created)

	fake.gateArmed.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost,
		httpSrv.URL+"/api/agents/"+created.ID+"/runs",
		strings.NewReader(`{"input":"second submission"}`))
	req.Header.Set("Content-Type", "application/json")
	runA, err := client.Do(req)
	if err != nil {
		t.Fatalf("run A: %v", err)
	}
	defer runA.Body.Close()

	conflict := postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/runs", map[string]string{"input": "nope"})
	if conflict.StatusCode != http.StatusConflict {
		t.Fatalf("concurrent run: status %d, want 409", conflict.StatusCode)
	}
	conflict.Body.Close()

	close(fake.gate)
	events := sseEvents(t, runA)
	var last string
	for _, e := range events {
		if e["type"] == "done" {
			last, _ = e["output"].(string)
		}
		if e["type"] == "error" {
			t.Fatalf("run A errored: %v", e)
		}
	}
	if last != "gate open" {
		t.Fatalf("run A done output = %q, want %q", last, "gate open")
	}

	next := postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/runs", map[string]string{"input": "third"})
	if next.StatusCode != http.StatusOK {
		t.Fatalf("post-busy run: status %d", next.StatusCode)
	}
	sseEvents(t, next)
	next.Body.Close()
	if bodies := fake.requestBodies(); len(bodies) != 3 {
		t.Fatalf("provider got %d requests, want 3", len(bodies))
	}
}

func TestRunValidationAndRoutineJSONEndpoints(t *testing.T) {
	registerTestTool()
	buses := newWorkerBuses(t)
	srv := New(buses, WithInsecureNoAuth())
	httpSrv := httptest.NewServer(srv.Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 10 * time.Second}

	expectStatus(t, postJSON(t, client, httpSrv.URL+"/api/agents/missing/runs", map[string]string{"input": "x"}), http.StatusNotFound)

	create := postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{
		"adapter": "openai", "model": "gpt-test", "apiKey": "test",
		"baseURL": "http://127.0.0.1:1",
	})
	var created webproto.SessionSummary
	decodeJSON(t, create, &created)

	expectStatus(t, postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/runs", map[string]string{"input": ""}), http.StatusBadRequest)
	expectStatus(t, postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{"adapter": "openai"}), http.StatusBadRequest)

	// POST /api/agents/:id/routines — malformed JSON returns 400.
	badReq, _ := http.NewRequest(http.MethodPost, httpSrv.URL+"/api/agents/"+created.ID+"/routines", strings.NewReader("{bad-json"))
	badReq.Header.Set("Content-Type", "application/json")
	badResp, err := client.Do(badReq)
	if err != nil {
		t.Fatalf("malformed POST routine: %v", err)
	}
	expectStatus(t, badResp, http.StatusBadRequest)

	// POST /api/agents/:id/routines — valid payload returns 201 Created.
	rtnResp := postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/routines", map[string]any{
		"title":       "Nightly Audit",
		"prompt":      "check repository status",
		"intervalSec": 0,
	})
	if rtnResp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(rtnResp.Body)
		t.Fatalf("POST /api/agents/:id/routines status = %d body = %s, want 201", rtnResp.StatusCode, body)
	}
	var rtn webproto.Routine
	decodeJSON(t, rtnResp, &rtn)
	if rtn.ID == "" || rtn.Title != "Nightly Audit" {
		t.Fatalf("created routine = %+v", rtn)
	}

	// GET /api/agents/:id/routines returns the created routine.
	listResp, err := client.Get(httpSrv.URL + "/api/agents/" + created.ID + "/routines")
	if err != nil {
		t.Fatalf("GET routines: %v", err)
	}
	var list []webproto.Routine
	decodeJSON(t, listResp, &list)
	if len(list) != 1 || list[0].ID != rtn.ID {
		t.Fatalf("routines = %+v, want [%s]", list, rtn.ID)
	}

	// DELETE /api/agents/:id/routines/:routineID returns 204 No Content.
	expectStatus(t, requestJSON(t, client, http.MethodDelete, httpSrv.URL+"/api/agents/"+created.ID+"/routines/"+rtn.ID, nil), http.StatusNoContent)

	// Deleting again or unknown routine/agent returns 404.
	expectStatus(t, requestJSON(t, client, http.MethodDelete, httpSrv.URL+"/api/agents/"+created.ID+"/routines/"+rtn.ID, nil), http.StatusNotFound)
	expectStatus(t, requestJSON(t, client, http.MethodDelete, httpSrv.URL+"/api/agents/missing/routines/"+rtn.ID, nil), http.StatusNotFound)
}
