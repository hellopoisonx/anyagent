// Command tui is a minimal terminal client for a running anyagent backend
// (cmd/anyagent). Stdlib only: it creates one agent over REST, then loops
// reading lines from stdin and streaming each run's SSE events to the
// terminal.
//
// Environment:
//
//	ANYAGENT_URL     backend base URL (default "http://127.0.0.1:8080")
//	ANYAGENT_ADAPTER adapter ID (default "deepseek")
//	ANYAGENT_MODEL   model name (default "deepseek-flash")
//
// Commands: /quit exits, /agent prints the session ID.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "tui: "+format+"\n", args...)
	os.Exit(1)
}

// sseEvent mirrors loop.Event — the wire form the backend forwards as SSE.
type sseEvent struct {
	Type      string `json:"type"`
	Turn      int    `json:"turn,omitempty"`
	Delta     string `json:"delta,omitempty"`
	CallID    string `json:"callID,omitempty"`
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
	Output    string `json:"output,omitempty"`
}

const (
	dim   = "\x1b[2m"
	red   = "\x1b[31m"
	bold  = "\x1b[1m"
	reset = "\x1b[0m"
)

func main() {
	base := strings.TrimRight(env("ANYAGENT_URL", "http://127.0.0.1:8080"), "/")
	adapter := env("ANYAGENT_ADAPTER", "deepseek")
	model := env("ANYAGENT_MODEL", "deepseek-flash")

	agentID := createAgent(base, adapter, model, os.Getenv("DEEPSEEK_API_KEY"))
	fmt.Printf("%s[%s]%s %s ready; type a message, /agent shows the ID, /quit exits.\n",
		bold, agentID, reset, model)

	in := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("you> ")
		if !in.Scan() {
			break // EOF (Ctrl+D)
		}
		line := strings.TrimSpace(in.Text())
		if line == "" {
			continue
		}
		switch line {
		case "/quit":
			fmt.Println("bye")
			return
		case "/agent":
			fmt.Println(agentID)
			continue
		}
		if err := run(base, agentID, line); err != nil {
			fmt.Printf("%serror: %v%s\n", red, err, reset)
		}
	}
}

// createAgent POSTs /api/agents and returns the new session ID; apiKey is
// passed through so the backend adapter can authenticate (empty allowed if
// the backend has its own key).
func createAgent(base, adapter, model, apiKey string) string {
	body, _ := json.Marshal(map[string]string{
		"adapter": adapter,
		"model":   model,
		"apiKey":  apiKey,
	})
	resp, err := http.Post(base+"/api/agents", "application/json", bytes.NewReader(body))
	if err != nil {
		fail("create agent: %v (is the backend running at %s?)", err, base)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		fail("create agent: HTTP %d: %s", resp.StatusCode, b)
	}
	var created struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil || created.ID == "" {
		fail("decode created agent: %v", err)
	}
	return created.ID
}

// run streams one /runs SSE cycle, rendering events as they arrive.
func run(base, agentID, input string) error {
	body, _ := json.Marshal(map[string]string{"input": input})
	resp, err := http.Post(base+"/api/agents/"+agentID+"/runs", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, b)
	}

	in := bufio.NewScanner(resp.Body)
	in.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for in.Scan() {
		line := in.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev sseEvent
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			return fmt.Errorf("decode event %q: %w", line, err)
		}
		render(ev)
		if ev.Type == "done" || ev.Type == "error" {
			return nil
		}
	}
	return in.Err()
}

// render prints one event; reasoning is dimmed, text streams inline.
func render(ev sseEvent) {
	switch ev.Type {
	case "turn":
		fmt.Printf("%s-- turn %d --%s\n", dim, ev.Turn, reset)
	case "reasoning":
		fmt.Printf("%s%s%s", dim, ev.Delta, reset)
	case "text":
		fmt.Print(ev.Delta)
	case "tool_call":
		fmt.Printf("\n%s[tool] %s(%s)%s\n", dim, ev.Name, ev.Arguments, reset)
	case "tool_result":
		out := ev.Output
		if len(out) > 200 {
			out = out[:200] + "…"
		}
		fmt.Printf("%s[result] %s%s\n", dim, strings.ReplaceAll(out, "\n", " "), reset)
	case "done":
		fmt.Printf("\n%s%s%s\n\n", bold, ev.Output, reset)
	case "error":
		fmt.Printf("\n%s%s%s\n\n", red, ev.Output, reset)
	}
}
