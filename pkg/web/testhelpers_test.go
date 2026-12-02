package web

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"go.uber.org/zap/zapcore"

	"anyagent/pkg/ai"
	_ "anyagent/pkg/ai/adapter/openai" // register the openai adapter
	"anyagent/pkg/ai/aitest"
	"anyagent/pkg/logs"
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
// closes (busy/drain tests); it signals arrival on hit.
type fakeProvider struct {
	mu     sync.Mutex
	bodies []string

	script    []string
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
	payload := ""
	if idx < len(f.script) {
		payload = f.script[idx]
	}
	f.mu.Unlock()

	if idx == f.gateIdx && f.gateArmed.Load() {
		select {
		case f.hit <- struct{}{}:
		default:
		}
		<-f.gate
	}
	if payload == "" {
		payload = aitest.TextTurn("unexpected request")
	}

	w.Header().Set("Content-Type", "text/event-stream")
	fmt.Fprint(w, payload)
}

func (f *fakeProvider) requestBodies() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.bodies...)
}

func toolTurn() string {
	return aitest.ToolCallTurn("pondering", "call_1", "echo", map[string]string{"text": "Hello from echo tool."})
}

func asyncToolTurn() string {
	return aitest.ToolCallTurn("defer it", "call_1", "echo", map[string]any{"text": "slow payload", "async": true})
}

func callTurn(callID, name string, args map[string]any) string {
	return aitest.ToolCallTurn("", callID, name, args)
}

func textTurn(pieces ...string) string {
	return aitest.TextTurn(pieces...)
}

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

func requestJSON(t *testing.T, client *http.Client, method, url string, body any) *http.Response {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal %s body: %v", method, err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, url, reader)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	return resp
}

func decodeJSON(t *testing.T, resp *http.Response, v any) {
	t.Helper()
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
		t.Fatalf("decode %s: %v", resp.Request.URL, err)
	}
}

func expectStatus(t *testing.T, resp *http.Response, want int) {
	t.Helper()
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != want {
		t.Errorf("%s %s: status %d, want %d (body %s)", resp.Request.Method, resp.Request.URL, resp.StatusCode, want, body)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal %v: %v", v, err)
	}
	return string(raw)
}

type sseReader struct{ sc *bufio.Scanner }

func newSSEReader(resp *http.Response) *sseReader {
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	return &sseReader{sc: sc}
}

func (r *sseReader) decode(t *testing.T, line string) map[string]any {
	t.Helper()
	var e map[string]any
	if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &e); err != nil {
		t.Fatalf("decode SSE event %q: %v", line, err)
	}
	return e
}

func (r *sseReader) expect(t *testing.T, kind string) map[string]any {
	t.Helper()
	for r.sc.Scan() {
		line := r.sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		e := r.decode(t, line)
		if typ, _ := e["type"].(string); typ == kind {
			return e
		}
		switch e["type"] {
		case "approval_required", "approval_resolved", "tool_call", "tool_result", "error":
			t.Fatalf("unexpected %v event while waiting for %s: %v", e["type"], kind, e)
		}
	}
	t.Fatalf("SSE stream closed while waiting for %s: %v", kind, r.sc.Err())
	return nil
}

func (r *sseReader) drain(t *testing.T) {
	t.Helper()
	for r.sc.Scan() {
		line := r.sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		if e := r.decode(t, line); e["type"] == "error" {
			t.Fatalf("stream reported error: %v", e)
		}
	}
	if err := r.sc.Err(); err != nil {
		t.Fatalf("read SSE body: %v", err)
	}
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func WithTestQuietLevel() logs.Option {
	return logs.WithLevel(zapcore.InfoLevel)
}
