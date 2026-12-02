// Package aitest provides shared OpenAI Responses SSE test fixtures and fake
// HTTP servers so integration tests across packages do not duplicate wire JSON.
package aitest

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// SSE formats one or more JSON data payloads as an OpenAI Responses SSE stream.
func SSE(lines ...string) string {
	var b strings.Builder
	for _, l := range lines {
		b.WriteString("data: ")
		b.WriteString(l)
		b.WriteString("\n\n")
	}
	return b.String()
}

// Delta renders a streaming delta JSON frame (e.g. response.output_text.delta).
func Delta(kind, text string) string {
	b, _ := json.Marshal(map[string]string{"type": kind, "delta": text})
	return string(b)
}

// TextItem builds an assistant message output item containing output_text.
func TextItem(text string) map[string]any {
	return map[string]any{
		"type":   "message",
		"id":     "m1",
		"role":   "assistant",
		"status": "completed",
		"content": []map[string]any{{
			"type":        "output_text",
			"text":        text,
			"annotations": []any{},
		}},
	}
}

// ReasoningItem builds a reasoning output item containing reasoning_text.
func ReasoningItem(text string) map[string]any {
	return map[string]any{
		"type":    "reasoning",
		"id":      "rs1",
		"summary": []any{},
		"content": []any{map[string]any{"type": "reasoning_text", "text": text}},
	}
}

// FunctionCallItem builds a function_call output item. If args is not already
// a string, it is JSON-marshaled into the wire arguments string.
func FunctionCallItem(callID, name string, args any) map[string]any {
	argStr, ok := args.(string)
	if !ok {
		b, _ := json.Marshal(args)
		argStr = string(b)
	}
	return map[string]any{
		"type":      "function_call",
		"id":        "fc1",
		"call_id":   callID,
		"name":      name,
		"arguments": argStr,
		"status":    "completed",
	}
}

// Completed renders a terminal response.completed JSON frame with output items.
func Completed(items ...any) string {
	b, _ := json.Marshal(map[string]any{
		"type": "response.completed",
		"response": map[string]any{
			"id":         "resp",
			"object":     "response",
			"created_at": 1,
			"status":     "completed",
			"model":      "gpt-test",
			"output":     items,
		},
	})
	return string(b)
}

// TextTurn renders an SSE body emitting output_text deltas followed by a
// terminal response.completed message item.
func TextTurn(pieces ...string) string {
	lines := make([]string, 0, len(pieces)+1)
	for _, p := range pieces {
		lines = append(lines, Delta("response.output_text.delta", p))
	}
	lines = append(lines, Completed(TextItem(strings.Join(pieces, ""))))
	return SSE(lines...)
}

// ToolCallTurn renders an SSE body emitting an optional reasoning delta and a
// terminal response.completed carrying the optional reasoning item and tool call.
func ToolCallTurn(reasoning, callID, name string, args any) string {
	var lines []string
	var items []any
	if reasoning != "" {
		lines = append(lines, Delta("response.reasoning_text.delta", reasoning))
		items = append(items, ReasoningItem(reasoning))
	}
	items = append(items, FunctionCallItem(callID, name, args))
	lines = append(lines, Completed(items...))
	return SSE(lines...)
}

// NewStaticServer starts a fake Responses SSE server replying with TextTurn(text)
// on every request and registers t.Cleanup(srv.Close).
func NewStaticServer(t testing.TB, text string) *httptest.Server {
	t.Helper()
	body := TextTurn(text)
	return NewDynamicServer(t, func([]byte) string { return body })
}

// NewDynamicServer starts a fake Responses SSE server whose SSE body is produced
// by fn for each incoming request body, registering t.Cleanup(srv.Close).
func NewDynamicServer(t testing.TB, fn func(reqBody []byte) string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, fn(body))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// SequenceServer serves a predetermined list of SSE turn bodies in order and
// records all raw request bodies received.
type SequenceServer struct {
	*httptest.Server
	mu     sync.Mutex
	turns  []string
	idx    int
	bodies []string
}

// NewSequenceServer starts a SequenceServer serving turns in order and registers
// t.Cleanup(srv.Close).
func NewSequenceServer(t testing.TB, turns ...string) *SequenceServer {
	t.Helper()
	s := &SequenceServer{turns: append([]string(nil), turns...)}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.bodies = append(s.bodies, string(raw))
		var body string
		if s.idx < len(s.turns) {
			body = s.turns[s.idx]
			s.idx++
		}
		s.mu.Unlock()
		if body == "" {
			http.Error(w, "unexpected extra turn", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(s.Close)
	return s
}

// Requests returns a snapshot of all raw request bodies received so far.
func (s *SequenceServer) Requests() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.bodies...)
}
