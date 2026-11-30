// smoke.go is the minimal end-to-end test script: it boots a scripted fake
// Responses API, starts the real gin web server over a real bus, creates an
// agent session over HTTP and streams one full agent cycle — turn 1 calls
// the real meta `read` tool on a temp note, turn 2 answers — asserting every
// event kind on the way. Exit code 0 = pass.
//
// Usage: go run ./scripts/smoke.go   (or ./scripts/smoke.sh)
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	_ "anyagent/pkg/ai/adapter/openai" // register the openai adapter
	"anyagent/pkg/bus"
	_ "anyagent/pkg/tools/meta" // register the real meta tools
	"anyagent/pkg/web"
	"anyagent/pkg/worker"
)

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "SMOKE FAIL: "+format+"\n", args...)
	os.Exit(1)
}

// --- fake Responses API -------------------------------------------------

func sse(lines ...string) string { return strings.Join(lines, "") }

func delta(kind, text string) string {
	b, _ := json.Marshal(map[string]string{"type": kind, "delta": text})
	return "data: " + string(b) + "\n\n"
}

func completed(output string) string {
	b, _ := json.Marshal(map[string]any{
		"type":     "response.completed",
		"response": map[string]any{"id": "r", "object": "response", "created_at": 1, "status": "completed", "model": "smoke-model", "output": json.RawMessage(output)},
	})
	return "data: " + string(b) + "\n\n"
}

func newFakeProvider(notePath, noteContent string) *httptest.Server {
	reasoning, _ := json.Marshal(map[string]any{
		"type": "reasoning", "id": "rs", "summary": []any{},
		"content": []any{map[string]any{"type": "reasoning_text", "text": "reading the note"}},
	})
	args, _ := json.Marshal(map[string]string{"path": notePath})
	call, _ := json.Marshal(map[string]any{
		"type": "function_call", "id": "fc", "call_id": "call_smoke",
		"name": "read", "arguments": string(args), "status": "completed",
	})
	msg, _ := json.Marshal([]map[string]any{{
		"type": "message", "id": "m", "role": "assistant", "status": "completed",
		"content": []map[string]any{{"type": "output_text", "text": "note says: " + noteContent, "annotations": []any{}}},
	}})

	requests := 0
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.Header().Set("Content-Type", "text/event-stream") // must precede first write
		if requests == 1 {
			fmt.Fprint(w, sse(delta("response.reasoning_text.delta", "reading the note"),
				completed("["+string(reasoning)+","+string(call)+"]")))
			return
		}
		fmt.Fprint(w, sse(delta("response.output_text.delta", "note says: "),
			delta("response.output_text.delta", noteContent), completed(string(msg))))
	}))
}

// --- smoke ---------------------------------------------------------------

func post(client *http.Client, url, body string) *http.Response {
	resp, err := client.Post(url, "application/json", bytes.NewReader([]byte(body)))
	if err != nil {
		fail("POST %s: %v", url, err)
	}
	return resp
}

func main() {
	note, err := os.CreateTemp("", "smoke-note-*.txt")
	if err != nil {
		fail("temp note: %v", err)
	}
	defer os.Remove(note.Name())
	note.WriteString("hello from smoke")
	note.Close()

	const noteContent = "hello from smoke"
	provider := newFakeProvider(note.Name(), noteContent)
	defer provider.Close()

	buses := bus.NewManager()
	defer buses.Close()
	worker.AttachManager(buses)
	api := httptest.NewServer(web.New(buses).Routes())
	defer api.Close()
	client := &http.Client{Timeout: 30 * time.Second}

	// Create a session wired to the fake provider.
	create := post(client, api.URL+"/api/agents", fmt.Sprintf(
		`{"adapter":"openai","model":"smoke-model","apiKey":"test","baseURL":%q}`, provider.URL))
	if create.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(create.Body)
		fail("create agent: status %d body %s", create.StatusCode, body)
	}
	var created struct {
		ID string `json:"id"`
	}
	json.NewDecoder(create.Body).Decode(&created)
	create.Body.Close()
	fmt.Printf("agent %s created\n", created.ID)

	// Run one full cycle; print every SSE event as it arrives.
	run, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		api.URL+"/api/agents/"+created.ID+"/runs", strings.NewReader(`{"input":"read the note and tell me what it says"}`))
	if err != nil {
		fail("run request: %v", err)
	}
	run.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(run)
	if err != nil {
		fail("run: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		fail("run: status %d body %s", resp.StatusCode, body)
	}

	var (
		turns                      int
		sawToolCall, sawToolResult bool
		toolArgs                   string
		texts, results             strings.Builder
		doneOutput                 string
	)
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var e map[string]any
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &e); err != nil {
			fail("bad SSE line %q: %v", line, err)
		}
		fmt.Println("  " + line)
		switch e["type"] {
		case "turn":
			turns++
		case "text":
			texts.WriteString(e["delta"].(string))
		case "tool_call":
			sawToolCall = e["name"] == "read"
			toolArgs, _ = e["arguments"].(string)
		case "tool_result":
			sawToolResult = true
			results.WriteString(e["output"].(string))
		case "done":
			doneOutput, _ = e["output"].(string)
		case "error":
			fail("stream error event: %v", e)
		}
	}

	want := "note says: " + noteContent
	switch {
	case turns != 2:
		fail("turns = %d, want 2", turns)
	case !sawToolCall || !strings.Contains(toolArgs, note.Name()):
		fail("tool_call for read missing: saw=%v args=%q", sawToolCall, toolArgs)
	case !sawToolResult || results.String() != noteContent:
		fail("tool_result = %q, want exactly %q (the real read tool must succeed)", results.String(), noteContent)
	case texts.String() != want || doneOutput != want:
		fail("answer = %q (done %q), want %q", texts.String(), doneOutput, want)
	}
	fmt.Println("SMOKE PASS: full agent cycle over HTTP (model → read tool → final answer)")
}
