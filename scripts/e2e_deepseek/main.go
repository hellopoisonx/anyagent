// e2e_deepseek.go is the REAL end-to-end test: real gin web server over a
// real bus, session created over HTTP, SSE events asserted, generation goes
// to the actual DeepSeek Responses API — no fake provider.
//
// Usage: go run ./scripts/e2e_deepseek   (or ./scripts/e2e_deepseek.sh)
package main

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	_ "anyagent/pkg/ai/adapter/deepseek" // register the deepseek adapter
	"anyagent/pkg/bus"
	_ "anyagent/pkg/resource/builtin" // register built-in resource resolvers
	_ "anyagent/pkg/tools/meta"       // register the real meta tools
	"anyagent/pkg/web"
	"anyagent/pkg/webproto"
	"anyagent/pkg/worker"
	"anyagent/scripts/internal/runner"
)

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "E2E FAIL: "+format+"\n", args...)
	os.Exit(1)
}

func stdinInput() (string, bool) {
	stat, err := os.Stdin.Stat()
	if err != nil {
		fail("stdin stat: %v", err)
	}
	if stat.Mode()&os.ModeCharDevice != 0 {
		return "", false
	}
	b, err := io.ReadAll(os.Stdin)
	if err != nil {
		fail("read stdin: %v", err)
	}
	return strings.TrimSpace(string(b)), true
}

func main() {
	start := time.Now()
	apiKey := os.Getenv("DEEPSEEK_API_KEY")
	if apiKey == "" {
		fail("DEEPSEEK_API_KEY is not set; export it first (the adapter default base URL is https://api.deepseek.com)")
	}

	pipedInput, piped := stdinInput()
	if piped && pipedInput == "" {
		fail("stdin was piped but empty")
	}

	var notePath, noteContent string
	input := pipedInput
	if !piped {
		var suffix [8]byte
		_, _ = rand.Read(suffix[:])
		noteContent = "deepseek-e2e marker " + hex.EncodeToString(suffix[:]) + ": the real read tool executed"
		var err error
		notePath, err = runner.MakeNote("deepseek-e2e-*.txt", noteContent)
		if err != nil {
			fail("%v", err)
		}
		defer os.Remove(notePath)
		input = fmt.Sprintf("Use the read tool to read the file %s, then reply with the file's exact content and nothing else.", notePath)
	}

	buses := bus.NewManager()
	defer buses.Close()
	worker.AttachManager(buses)
	api := httptest.NewServer(web.New(buses, web.WithInsecureNoAuth()).Routes())
	defer api.Close()

	client := &http.Client{Timeout: 30 * time.Second}
	agentID, err := runner.CreateAgent(client, api.URL, webproto.SessionCreateRequest{
		Adapter:  "deepseek",
		Model:    "deepseek-flash",
		APIKey:   apiKey,
		Effort:   webproto.EffortLow,
		MaxTurns: 6,
	})
	if err != nil {
		fail("%v", err)
	}
	defer runner.DeleteAgent(client, api.URL, agentID)
	fmt.Printf("agent %s created (deepseek-flash, real API)\n", agentID)

	streamClient := &http.Client{Timeout: 180 * time.Second}
	sum, err := runner.StreamRun(streamClient, api.URL, agentID, input, os.Stdout)
	if err != nil {
		fail("%v", err)
	}

	if piped {
		if sum.Turns < 1 || strings.TrimSpace(sum.DoneOutput) == "" {
			fail("turns=%d done=%q, want >=1 turn and non-empty done output", sum.Turns, sum.DoneOutput)
		}
		fmt.Printf("E2E PASS: custom-input DeepSeek cycle over HTTP in %s\n", time.Since(start).Round(time.Millisecond))
		return
	}

	switch {
	case sum.Turns < 2:
		fail("turns = %d, want >= 2 (tool turn + answer turn)", sum.Turns)
	case !sum.SawReadCall || !strings.Contains(sum.ToolArgs, notePath):
		fail("tool_call for read missing: saw=%v args=%q", sum.SawReadCall, sum.ToolArgs)
	case sum.Results != noteContent:
		fail("tool_result = %q, want exactly %q (the real read tool must succeed)", sum.Results, noteContent)
	case !strings.Contains(sum.DoneOutput, noteContent):
		fail("answer %q does not contain the note content %q", sum.DoneOutput, noteContent)
	}
	fmt.Printf("E2E PASS: real DeepSeek cycle over HTTP in %s (model → read tool → final answer)\n", time.Since(start).Round(time.Millisecond))
}
