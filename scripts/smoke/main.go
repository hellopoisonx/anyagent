// Command smoke is the minimal end-to-end test script: it boots a scripted fake
// Responses API, starts the real gin web server over a real bus, creates an
// agent session over HTTP and streams one full agent cycle — turn 1 calls
// the real meta `read` tool on a temp note, turn 2 answers — asserting every
// event kind on the way. Exit code 0 = pass.
//
// Usage: go run ./scripts/smoke   (or ./scripts/smoke.sh)
package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	_ "anyagent/pkg/ai/adapter/openai" // register the openai adapter
	"anyagent/pkg/ai/aitest"
	"anyagent/pkg/bus"
	_ "anyagent/pkg/resource/builtin" // register built-in resource resolvers
	_ "anyagent/pkg/tools/meta"       // register the real meta tools
	"anyagent/pkg/web"
	"anyagent/pkg/webproto"
	"anyagent/pkg/worker"
	"anyagent/scripts/internal/runner"
)

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "SMOKE FAIL: "+format+"\n", args...)
	os.Exit(1)
}

func newFakeProvider(notePath, noteContent string) *httptest.Server {
	turn1 := aitest.ToolCallTurn("reading the note", "call_smoke", "read", map[string]string{"path": notePath})
	turn2 := aitest.TextTurn("note says: ", noteContent)
	requests := 0
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.Header().Set("Content-Type", "text/event-stream")
		if requests == 1 {
			fmt.Fprint(w, turn1)
			return
		}
		fmt.Fprint(w, turn2)
	}))
}

func main() {
	const noteContent = "hello from smoke"
	notePath, err := runner.MakeNote("smoke-note-*.txt", noteContent)
	if err != nil {
		fail("%v", err)
	}
	defer os.Remove(notePath)

	provider := newFakeProvider(notePath, noteContent)
	defer provider.Close()

	buses := bus.NewManager()
	defer buses.Close()
	worker.AttachManager(buses)
	api := httptest.NewServer(web.New(buses, web.WithInsecureNoAuth()).Routes())
	defer api.Close()

	client := &http.Client{Timeout: 30 * time.Second}
	agentID, err := runner.CreateAgent(client, api.URL, webproto.SessionCreateRequest{
		Adapter: "openai",
		Model:   "smoke-model",
		APIKey:  "test",
		BaseURL: provider.URL,
	})
	if err != nil {
		fail("%v", err)
	}
	fmt.Printf("agent %s created\n", agentID)

	sum, err := runner.StreamRun(client, api.URL, agentID, "read the note and tell me what it says", os.Stdout)
	if err != nil {
		fail("%v", err)
	}

	want := "note says: " + noteContent
	switch {
	case sum.Turns != 2:
		fail("turns = %d, want 2", sum.Turns)
	case !sum.SawReadCall || !strings.Contains(sum.ToolArgs, notePath):
		fail("tool_call for read missing: saw=%v args=%q", sum.SawReadCall, sum.ToolArgs)
	case sum.Results != noteContent:
		fail("tool_result = %q, want exactly %q (the real read tool must succeed)", sum.Results, noteContent)
	case sum.Texts != want || sum.DoneOutput != want:
		fail("answer = %q (done %q), want %q", sum.Texts, sum.DoneOutput, want)
	}
	fmt.Println("SMOKE PASS: full agent cycle over HTTP (model → read tool → final answer)")
}
