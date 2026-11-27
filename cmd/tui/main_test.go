package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	_ "anyagent/pkg/ai/adapter/openai" // the session's adapter; the scripted model below answers instead
	"anyagent/pkg/bus"
	_ "anyagent/pkg/tools/meta" // register the real read tool
	"anyagent/pkg/web"
)

func TestParseVerdict(t *testing.T) {
	for _, tc := range []struct {
		line string
		want approvalDecision
	}{
		{"y", approvalDecision{Approved: true}},
		{"n not now", approvalDecision{Reason: "not now"}},
		{" A ", approvalDecision{Approved: true, Remember: true}},
		{"d\tbye", approvalDecision{Remember: true, Reason: "bye"}},
	} {
		if got, ok := parseVerdict(tc.line); !ok || got != tc.want {
			t.Errorf("parseVerdict(%q) = %+v, %v; want %+v, true", tc.line, got, ok, tc.want)
		}
	}
	for _, line := range []string{"", "yes", "/quit"} {
		if _, ok := parseVerdict(line); ok {
			t.Errorf("parseVerdict(%q) accepted", line)
		}
	}
}

// TestApprovalCard drives main end to end against the real web server and
// executor in ask mode: the scripted model calls read, the card consumes
// the verdict from stdin, and the cycle resumes.
func TestApprovalCard(t *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	time.AfterFunc(30*time.Second, func() { panic("cmd/tui: approval card test did not finish in 30s") })

	note := filepath.Join(t.TempDir(), "note.txt")
	if err := os.WriteFile(note, []byte("hello from note"), 0o644); err != nil {
		t.Fatal(err)
	}

	// The model calls read until a tool result is replayed back to it.
	args, _ := json.Marshal(map[string]string{"path": note})
	call, _ := json.Marshal(map[string]any{
		"type": "function_call", "id": "fc", "call_id": "call_card",
		"name": "read", "arguments": string(args), "status": "completed",
	})
	answer, _ := json.Marshal([]map[string]any{{
		"type": "message", "id": "m", "role": "assistant", "status": "completed",
		"content": []map[string]any{{"type": "output_text", "text": "done reading", "annotations": []any{}}},
	}})
	completed := func(output string) string {
		b, _ := json.Marshal(map[string]any{"type": "response.completed", "response": map[string]any{
			"id": "r", "object": "response", "created_at": 1, "status": "completed", "model": "m", "output": json.RawMessage(output),
		}})
		return "data: " + string(b) + "\n\n"
	}
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "text/event-stream") // must precede the first write
		if bytes.Contains(body, []byte(`"function_call_output"`)) {
			fmt.Fprint(w, completed(string(answer)))
			return
		}
		fmt.Fprint(w, completed("["+string(call)+"]"))
	}))
	defer model.Close()

	buses := bus.NewManager()
	defer buses.Close()
	engine := web.New(buses).Routes()
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// main has no baseURL knob: point every new session at the model above.
		if r.Method == http.MethodPost && r.URL.Path == "/api/agents" {
			var body map[string]any
			json.NewDecoder(r.Body).Decode(&body)
			body["baseURL"] = model.URL
			raw, _ := json.Marshal(body)
			r.Body = io.NopCloser(bytes.NewReader(raw))
		}
		engine.ServeHTTP(w, r)
	}))
	defer api.Close()
	t.Setenv("ANYAGENT_URL", api.URL)
	t.Setenv("ANYAGENT_ADAPTER", "openai")
	t.Setenv("ANYAGENT_MODEL", "m")
	t.Setenv("ANYAGENT_APPROVAL_MODE", "ask")
	t.Setenv("DEEPSEEK_API_KEY", "test")

	for _, tc := range []struct {
		name, input string
		wants       []string
	}{
		{
			"remembered approval", "read the note\na\n/quit\n",
			[]string{"approval required: read (read)", "approved (remembered)", "hello from note"},
		},
		{
			"denial with reason", "read the note\nn not today\n/quit\n",
			[]string{"read denied", "execution denied: not today"},
		},
		{"stdin closed at the card", "read the note\n", []string{"abandoned"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			screen := runMain(t, tc.input)
			for _, want := range tc.wants {
				if !strings.Contains(screen, want) {
					t.Errorf("screen lacks %q:\n%s", want, screen)
				}
			}
		})
	}
}

// runMain runs main with input on stdin and returns what it printed.
func runMain(t *testing.T, input string) string {
	t.Helper()
	kbd, writes, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprint(writes, input)
	writes.Close()
	screen, err := os.CreateTemp(t.TempDir(), "screen")
	if err != nil {
		t.Fatal(err)
	}
	stdin, stdout := os.Stdin, os.Stdout
	os.Stdin, os.Stdout = kbd, screen
	main()
	os.Stdin, os.Stdout = stdin, stdout
	screen.Close()
	out, _ := os.ReadFile(screen.Name())
	return string(out)
}
