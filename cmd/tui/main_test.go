package main

import (
	"bytes"
	"context"
	"encoding/json"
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
	"anyagent/pkg/ai/aitest"
	"anyagent/pkg/bus"
	_ "anyagent/pkg/resource/builtin"
	_ "anyagent/pkg/tools/meta" // register the real read tool
	"anyagent/pkg/web"
	"anyagent/pkg/webproto"
	"anyagent/pkg/worker"
)

func TestParseVerdict(t *testing.T) {
	for _, tc := range []struct {
		line string
		want webproto.ApprovalDecision
	}{
		{"y", webproto.ApprovalDecision{Approved: true}},
		{"n not now", webproto.ApprovalDecision{Reason: "not now"}},
		{" A ", webproto.ApprovalDecision{Approved: true, Remember: true}},
		{"d\tbye", webproto.ApprovalDecision{Remember: true, Reason: "bye"}},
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

func TestTUIClientAuthHeaders(t *testing.T) {
	var gotAuth, gotTenant string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotTenant = r.Header.Get("X-Anyagent-Tenant")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(webproto.SessionSummary{ID: "ag_1"})
	}))
	defer srv.Close()

	c := &tuiClient{base: srv.URL, authToken: "tok-secret", tenantID: "acme", http: srv.Client()}
	id, err := c.createAgent(context.Background(), "openai", "m", "", webproto.ApprovalYolo)
	if err != nil {
		t.Fatalf("createAgent: %v", err)
	}
	if id != "ag_1" {
		t.Fatalf("id = %q, want ag_1", id)
	}
	if gotAuth != "Bearer tok-secret" || gotTenant != "acme" {
		t.Fatalf("headers auth=%q tenant=%q, want Bearer tok-secret / acme", gotAuth, gotTenant)
	}
}

// TestApprovalCard drives main end to end against the real web server and
// executor in ask mode: the scripted model calls read, the card consumes
// the verdict from stdin, and the cycle resumes.
func TestApprovalCard(t *testing.T) {
	gin.SetMode(gin.ReleaseMode)
	note := filepath.Join(t.TempDir(), "note.txt")
	if err := os.WriteFile(note, []byte("hello from note"), 0o644); err != nil {
		t.Fatal(err)
	}

	model := aitest.NewDynamicServer(t, func(body []byte) string {
		if bytes.Contains(body, []byte(`"function_call_output"`)) {
			return aitest.SSE(aitest.Completed(aitest.TextItem("done reading")))
		}
		return aitest.SSE(aitest.Completed(aitest.FunctionCallItem("call_card", "read", map[string]string{"path": note})))
	})
	buses := bus.NewManager()
	defer buses.Close()
	worker.AttachManager(buses)
	engine := web.New(buses, web.WithInsecureNoAuth()).Routes()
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
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			var screen bytes.Buffer
			if err := run(ctx, os.Getenv, strings.NewReader(tc.input), &screen); err != nil {
				t.Fatalf("run: %v\nscreen:\n%s", err, screen.String())
			}
			for _, want := range tc.wants {
				if !strings.Contains(screen.String(), want) {
					t.Errorf("screen lacks %q:\n%s", want, screen.String())
				}
			}
		})
	}
}
