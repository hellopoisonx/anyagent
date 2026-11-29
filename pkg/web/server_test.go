package web

// End-to-end test over a scripted fake Responses API: no key, no network.
// It exercises the whole cycle — HTTP create → run (SSE) → loop turn →
// ctxmgr chain assemble → model stream → tool dispatch → next turn → final
// answer — plus the single-run busy guard.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"anyagent/pkg/ai"
	_ "anyagent/pkg/ai/adapter/openai" // register the openai adapter
	"anyagent/pkg/bus"
	"anyagent/pkg/tools"
)

// echoTool echoes its "text" argument back; the model-side fixture calls it.
type echoTool struct{}

func (echoTool) Definition() tools.Definition {
	return tools.Definition{
		Tool: ai.Tool{
			Name:        "echo",
			Description: "echoes the text argument back",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"text": map[string]any{"type": "string"},
				},
				"required": []string{"text"},
			},
		},
		Visibility: tools.VisibilityPreinstalled,
		Enabled:    true,
	}
}

func (echoTool) Execute(_ context.Context, raw string) (string, error) {
	var args struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal([]byte(raw), &args); err != nil {
		return "", err
	}
	return args.Text, nil
}

var registerTestTool = sync.OnceFunc(func() { tools.Register(echoTool{}) })

// fakeProvider serves scripted SSE responses in request order and records
// bodies. When gateArmed is set, the request at gateIdx blocks until gate
// closes (busy test); it signals arrival on hit.
type fakeProvider struct {
	mu     sync.Mutex
	bodies []string

	script    []string // pre-rendered SSE body per request index
	gateIdx   int
	gateArmed atomic.Bool
	gate      chan struct{}
	hit       chan struct{}
}

func (f *fakeProvider) handler(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	idx := len(f.bodies)
	f.bodies = append(f.bodies, string(body))
	sse := ""
	if idx < len(f.script) {
		sse = f.script[idx]
	}
	f.mu.Unlock()

	if idx == f.gateIdx && f.gateArmed.Load() {
		select {
		case f.hit <- struct{}{}:
		default:
		}
		<-f.gate
	}
	if sse == "" { // defensive: unscripted request gets a plain answer
		sse = completedBody("unexpected request")
	}

	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprint(w, sse)
}

func (f *fakeProvider) requestBodies() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.bodies...)
}

// sse renders one SSE body from data lines.
func sse(lines ...string) string {
	var b strings.Builder
	for _, l := range lines {
		b.WriteString("data: " + l + "\n\n")
	}
	return b.String()
}

func delta(kind, text string) string {
	b, _ := json.Marshal(map[string]string{"type": kind, "delta": text})
	return string(b)
}

// completedBody renders the terminal response.completed event with output items.
func completedBody(output string) string {
	b, _ := json.Marshal(map[string]any{
		"type":     "response.completed",
		"response": map[string]any{"id": "resp", "object": "response", "created_at": 1, "status": "completed", "model": "gpt-test", "output": json.RawMessage(output)},
	})
	return string(b)
}

func toolTurn() string {
	reasoning, _ := json.Marshal(map[string]any{
		"type": "reasoning", "id": "rs1", "summary": []any{},
		"content": []any{map[string]any{"type": "reasoning_text", "text": "pondering"}},
	})
	// arguments MUST be a JSON string on the wire, not an object.
	args, _ := json.Marshal(map[string]string{"text": "Hello from echo tool."})
	call, _ := json.Marshal(map[string]any{
		"type": "function_call", "id": "fc1", "call_id": "call_1", "name": "echo",
		"arguments": string(args), "status": "completed",
	})
	return sse(
		delta("response.reasoning_text.delta", "pondering"),
		completedBody("["+string(reasoning)+","+string(call)+"]"),
	)
}

// asyncToolTurn renders a turn whose function_call sets the async knob, so
// the executor replies with the placeholder and the outcome arrives later
// as a notification.
func asyncToolTurn() string {
	reasoning, _ := json.Marshal(map[string]any{
		"type": "reasoning", "id": "rs1", "summary": []any{},
		"content": []any{map[string]any{"type": "reasoning_text", "text": "defer it"}},
	})
	args, _ := json.Marshal(map[string]any{"text": "slow payload", "async": true})
	call, _ := json.Marshal(map[string]any{
		"type": "function_call", "id": "fc1", "call_id": "call_1", "name": "echo",
		"arguments": string(args), "status": "completed",
	})
	return sse(
		delta("response.reasoning_text.delta", "defer it"),
		completedBody("["+string(reasoning)+","+string(call)+"]"),
	)
}

func textTurn(pieces ...string) string {
	output, _ := json.Marshal([]map[string]any{{
		"type": "message", "id": "m1", "role": "assistant", "status": "completed",
		"content": []map[string]any{{"type": "output_text", "text": strings.Join(pieces, ""), "annotations": []any{}}},
	}})
	lines := make([]string, 0, len(pieces)+1)
	for _, p := range pieces {
		lines = append(lines, delta("response.output_text.delta", p))
	}
	return sse(append(lines, completedBody(string(output)))...)
}

// sseEvents drains an SSE response body into decoded loop events.
func sseEvents(t *testing.T, resp *http.Response) []map[string]any {
	t.Helper()
	var events []map[string]any
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var e map[string]any
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &e); err != nil {
			t.Fatalf("decode SSE event %q: %v", line, err)
		}
		events = append(events, e)
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("read SSE body: %v", err)
	}
	return events
}

func postJSON(t *testing.T, client *http.Client, url string, body any) *http.Response {
	t.Helper()
	raw, _ := json.Marshal(body)
	resp, err := client.Post(url, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	return resp
}

func TestFullCycleOverHTTP(t *testing.T) {
	registerTestTool()

	fake := &fakeProvider{script: []string{toolTurn(), textTurn("All done: ", "echo worked.")}}
	provider := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer provider.Close()

	buses := bus.NewManager()
	defer buses.Close()
	srv := New(buses)
	httpSrv := httptest.NewServer(srv.Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 30 * time.Second}

	// Create the session over HTTP.
	create := postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{
		"adapter": "openai", "model": "gpt-test", "apiKey": "test", "baseURL": provider.URL,
	})
	if create.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(create.Body)
		t.Fatalf("create agent: status %d body %s", create.StatusCode, body)
	}
	var created struct {
		ID string `json:"id"`
	}
	json.NewDecoder(create.Body).Decode(&created)
	create.Body.Close()
	if created.ID == "" {
		t.Fatal("create agent: empty id")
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

	// The provider saw exactly two requests: first with the tool declared,
	// second replaying the call with its output plus the user message.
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

// TestAsyncResultDrivesExtraTurnOverHTTP: an async tool call returns a
// placeholder; the completion arrives while the next turn is still open
// and must be held back behind that turn's closing assistant message, then
// drive one more turn that delivers it to the model as a user-carried
// notification — not end the cycle with an unseen result.
func TestAsyncResultDrivesExtraTurnOverHTTP(t *testing.T) {
	registerTestTool()

	fake := &fakeProvider{script: []string{
		asyncToolTurn(),
		textTurn("waiting"),
		textTurn("files: ", "slow payload"),
	}}
	provider := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer provider.Close()

	buses := bus.NewManager()
	defer buses.Close()
	srv := New(buses)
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
	var created struct {
		ID string `json:"id"`
	}
	json.NewDecoder(create.Body).Decode(&created)
	create.Body.Close()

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
	// Status bar: each turn's request opens with the status reminder; the
	// tool turn also carries the remaining-budget reminder.
	if !strings.Contains(bodies[1], "current_turn: 2") {
		t.Errorf("turn-2 request lacks the status reminder:\n%s", bodies[1])
	}
	if !strings.Contains(bodies[1], "remain_tool_call_turn: 7") {
		t.Errorf("turn-2 request lacks the remaining-turns reminder:\n%s", bodies[1])
	}
	if !strings.Contains(bodies[1], "pending_async_tool_calls: [inv_") {
		t.Errorf("turn-2 request lacks the pending async invocation:\n%s", bodies[1])
	}
	// Turn 3 carries the notification as a user message behind the
	// assistant message that closed turn 2.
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
	// Turn 3's status reminder follows the delivered notification and
	// reports no held-back async calls anymore.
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
		gateIdx: 1, // hold run A's turn-2 request mid-cycle
		gate:    make(chan struct{}),
		hit:     make(chan struct{}),
	}
	provider := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer provider.Close()

	buses := bus.NewManager()
	defer buses.Close()
	srv := New(buses)
	httpSrv := httptest.NewServer(srv.Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 30 * time.Second}

	create := postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{
		"adapter": "openai", "model": "gpt-test", "apiKey": "test", "baseURL": provider.URL,
	})
	var created struct {
		ID string `json:"id"`
	}
	json.NewDecoder(create.Body).Decode(&created)
	create.Body.Close()

	// First run reaches the gated second cycle turn... it consumes scripted
	// requests until the gate: arm the gate, fire the run, wait for the hit.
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

	// A second POST while the cycle is in flight must get 409 JSON.
	conflict := postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/runs", map[string]string{"input": "nope"})
	if conflict.StatusCode != http.StatusConflict {
		t.Fatalf("concurrent run: status %d, want 409", conflict.StatusCode)
	}
	conflict.Body.Close()

	// Release the gate; run A completes its cycle.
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

	// Slot is free again: a fresh cycle runs through (unscripted request
	// gets the defensive plain answer).
	next := postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/runs", map[string]string{"input": "third"})
	if next.StatusCode != http.StatusOK {
		t.Fatalf("post-busy run: status %d", next.StatusCode)
	}
	sseEvents(t, next) // read to EOF = cycle finished
	next.Body.Close()
	if bodies := fake.requestBodies(); len(bodies) != 3 {
		t.Fatalf("provider got %d requests, want 3", len(bodies))
	}
}

func TestRunValidation(t *testing.T) {
	registerTestTool()
	buses := bus.NewManager()
	defer buses.Close()
	srv := New(buses)
	httpSrv := httptest.NewServer(srv.Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 10 * time.Second}

	if resp := postJSON(t, client, httpSrv.URL+"/api/agents/missing/runs", map[string]string{"input": "x"}); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown agent run: status %d", resp.StatusCode)
	} else {
		resp.Body.Close()
	}

	create := postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{
		"adapter": "openai", "model": "gpt-test", "apiKey": "test",
		"baseURL": "http://127.0.0.1:1", // never contacted in this test
	})
	var created struct {
		ID string `json:"id"`
	}
	json.NewDecoder(create.Body).Decode(&created)
	create.Body.Close()

	if resp := postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/runs", map[string]string{"input": ""}); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty input: status %d, want 400", resp.StatusCode)
	} else {
		resp.Body.Close()
	}

	if resp := postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{"adapter": "openai"}); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("missing model: status %d, want 400", resp.StatusCode)
	} else {
		resp.Body.Close()
	}
}
