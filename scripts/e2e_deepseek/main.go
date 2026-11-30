// e2e_deepseek.go is the REAL end-to-end test: real gin web server over a
// real bus, session created over HTTP, SSE events asserted, generation goes
// to the actual DeepSeek Responses API — no fake provider.
//
// Input modes:
//   - Piped stdin (`echo "..." | ./scripts/e2e_deepseek.sh`): the piped text
//     becomes the agent input. Lenient assertions — real API round trip, at
//     least one turn, a done event with non-empty output, no error event.
//   - TTY / no piped stdin: built-in scenario — turn 1 must call the real
//     meta `read` tool on a temp note, turn 2 must answer with its content
//     (strict assertions; cannot be satisfied by cached or scripted answers).
//
// Requires DEEPSEEK_API_KEY in the environment (the deepseek adapter would
// fall back to it anyway; we fail fast with a clear message instead).
//
// Usage: go run ./scripts/e2e_deepseek   (or ./scripts/e2e_deepseek.sh)
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"time"

	_ "anyagent/pkg/ai/adapter/deepseek" // register the deepseek adapter
	"anyagent/pkg/bus"
	_ "anyagent/pkg/tools/meta" // register the real meta tools
	"anyagent/pkg/web"
	"anyagent/pkg/worker"
)

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "E2E FAIL: "+format+"\n", args...)
	os.Exit(1)
}

func post(client *http.Client, url, body string) *http.Response {
	resp, err := client.Post(url, "application/json", bytes.NewReader([]byte(body)))
	if err != nil {
		fail("POST %s: %v", url, err)
	}
	return resp
}

// stdinInput returns the piped stdin text and whether stdin was piped at all
// (a TTY means no piped input).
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

// makeNote writes the built-in scenario temp note and returns its path and
// exact content.
func makeNote() (path, content string) {
	note, err := os.CreateTemp("", "deepseek-e2e-*.txt")
	if err != nil {
		fail("temp note: %v", err)
	}
	var suffix [8]byte
	rand.Read(suffix[:])
	content = "deepseek-e2e marker " + hex.EncodeToString(suffix[:]) + ": the real read tool executed"
	note.WriteString(content)
	note.Close()
	return note.Name(), content
}

// boot starts the real gin server over a real bus; close is returned.
func boot() (api *httptest.Server, close func()) {
	buses := bus.NewManager()
	worker.AttachManager(buses)
	api = httptest.NewServer(web.New(buses).Routes())
	return api, func() {
		api.Close()
		buses.Close()
	}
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

	var (
		notePath    string
		noteContent string
		input       = pipedInput
	)
	if !piped {
		notePath, noteContent = makeNote()
		defer os.Remove(notePath)
		input = fmt.Sprintf("Use the read tool to read the file %s, then reply with the file's exact content and nothing else.", notePath)
	}

	api, closeAll := boot()
	defer closeAll()
	client := &http.Client{Timeout: 30 * time.Second}

	// Create a session on the real DeepSeek adapter (default base URL),
	// low effort to keep latency and cost down.
	create := post(client, api.URL+"/api/agents", fmt.Sprintf(
		`{"adapter":"deepseek","model":"deepseek-flash","apiKey":%q,"effort":"low","maxTurns":6}`, apiKey))
	if create.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(create.Body)
		fail("create agent: status %d body %s", create.StatusCode, body)
	}
	var created struct {
		ID string `json:"id"`
	}
	json.NewDecoder(create.Body).Decode(&created)
	create.Body.Close()
	defer func() {
		del, err := http.NewRequestWithContext(context.Background(), http.MethodDelete,
			api.URL+"/api/agents/"+created.ID, nil)
		if err == nil {
			if resp, err := client.Do(del); err == nil {
				resp.Body.Close()
			}
		}
	}()
	fmt.Printf("agent %s created (deepseek-flash, real API)\n", created.ID)

	run, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		api.URL+"/api/agents/"+created.ID+"/runs", strings.NewReader(fmt.Sprintf(`{"input":%q}`, input)))
	if err != nil {
		fail("run request: %v", err)
	}
	run.Header.Set("Content-Type", "application/json")
	streamClient := &http.Client{Timeout: 180 * time.Second}
	resp, err := streamClient.Do(run)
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
		results                    strings.Builder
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

	if piped {
		switch {
		case turns < 1:
			fail("turns = %d, want >= 1", turns)
		case strings.TrimSpace(doneOutput) == "":
			fail("done event missing or empty output")
		}
		fmt.Printf("E2E PASS: custom-input DeepSeek cycle over HTTP in %s\n", time.Since(start).Round(time.Millisecond))
		return
	}

	switch {
	case turns < 2:
		fail("turns = %d, want >= 2 (tool turn + answer turn)", turns)
	case !sawToolCall || !strings.Contains(toolArgs, notePath):
		fail("tool_call for read missing: saw=%v args=%q", sawToolCall, toolArgs)
	case !sawToolResult || results.String() != noteContent:
		fail("tool_result = %q, want exactly %q (the real read tool must succeed)", results.String(), noteContent)
	case !strings.Contains(doneOutput, noteContent):
		fail("answer %q does not contain the note content %q", doneOutput, noteContent)
	}
	fmt.Printf("E2E PASS: real DeepSeek cycle over HTTP in %s (model → read tool → final answer)\n", time.Since(start).Round(time.Millisecond))
}
