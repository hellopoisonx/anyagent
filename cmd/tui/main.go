// Command tui is a minimal terminal client for a running anyagent backend
// (cmd/anyagent). Stdlib only: it creates one agent over REST, then loops
// reading lines from stdin and streaming each run's SSE events to the
// terminal. A tool call the backend holds for approval prints a card and
// the run resumes once the verdict is posted.
//
// Environment:
//
//	ANYAGENT_URL           backend base URL (default "http://127.0.0.1:8080")
//	ANYAGENT_ADAPTER       adapter ID (default "deepseek")
//	ANYAGENT_MODEL         model name (default "deepseek-flash")
//	ANYAGENT_APPROVAL_MODE tool approval mode of the session: yolo (default),
//	                      write, read_only, ask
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
	"net/url"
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
	Type       string `json:"type"`
	Turn       int    `json:"turn,omitempty"`
	Delta      string `json:"delta,omitempty"`
	CallID     string `json:"callID,omitempty"`
	Name       string `json:"name,omitempty"`
	Arguments  string `json:"arguments,omitempty"`
	Permission string `json:"permission,omitempty"`
	Approved   *bool  `json:"approved,omitempty"`
	Remember   bool   `json:"remember,omitempty"`
	Output     string `json:"output,omitempty"`
}

const (
	dim    = "\x1b[2m"
	red    = "\x1b[31m"
	yellow = "\x1b[33m"
	bold   = "\x1b[1m"
	reset  = "\x1b[0m"
)

func main() {
	base := strings.TrimRight(env("ANYAGENT_URL", "http://127.0.0.1:8080"), "/")
	adapter := env("ANYAGENT_ADAPTER", "deepseek")
	model := env("ANYAGENT_MODEL", "deepseek-flash")

	mode := env("ANYAGENT_APPROVAL_MODE", "yolo")

	agentID := createAgent(base, adapter, model, os.Getenv("DEEPSEEK_API_KEY"), mode)
	fmt.Printf("%s[%s]%s %s approval=%s; type a message, /agent shows the ID, /quit exits.\n",
		bold, agentID, reset, model, mode)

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
		if err := run(in, base, agentID, line); err != nil {
			fmt.Printf("%serror: %v%s\n", red, err, reset)
		}
	}
}

// createAgent POSTs /api/agents and returns the new session ID; apiKey is
// passed through so the backend adapter can authenticate (empty allowed if
// the backend has its own key); approvalMode selects the tool approval
// gate (yolo, write, read_only, ask).
func createAgent(base, adapter, model, apiKey, approvalMode string) string {
	body, _ := json.Marshal(map[string]string{
		"adapter":      adapter,
		"model":        model,
		"apiKey":       apiKey,
		"approvalMode": approvalMode,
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

// run streams one /runs SSE cycle, rendering events as they arrive. kbd
// answers the approval card when the backend parks a tool call.
func run(kbd *bufio.Scanner, base, agentID, input string) error {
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
		switch ev.Type {
		case "approval_required":
			dec, ok := askApproval(kbd, ev)
			if !ok {
				return fmt.Errorf("approval for %s abandoned: stdin closed", ev.Name)
			}
			if err := resolve(base, agentID, ev.CallID, dec); err != nil {
				return fmt.Errorf("resolve approval: %w", err)
			}
		case "done", "error":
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
	case "approval_resolved":
		verdict := "denied"
		if ev.Approved != nil && *ev.Approved {
			verdict = "approved"
		}
		if ev.Remember {
			verdict += " (remembered)"
		}
		fmt.Printf("%s[approval] %s %s%s\n", dim, ev.Name, verdict, reset)
	case "done":
		fmt.Printf("\n%s%s%s\n\n", bold, ev.Output, reset)
	case "error":
		fmt.Printf("\n%s%s%s\n\n", red, ev.Output, reset)
	}
}

// approvalDecision mirrors the body of POST /api/agents/:id/approvals/:callID.
type approvalDecision struct {
	Approved bool   `json:"approved"`
	Remember bool   `json:"remember,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// parseVerdict reads one card answer: y/n settle this call, a/d also
// remember the verdict for the tool; the rest of the line is the reason.
func parseVerdict(line string) (approvalDecision, bool) {
	f := strings.Fields(strings.ToLower(line))
	if len(f) == 0 {
		return approvalDecision{}, false
	}
	dec := approvalDecision{
		Approved: f[0] == "y" || f[0] == "a",
		Remember: f[0] == "a" || f[0] == "d",
		Reason:   strings.Join(f[1:], " "),
	}
	switch f[0] {
	case "y", "n", "a", "d":
		return dec, true
	}
	return approvalDecision{}, false
}

// askApproval prints the approval card for ev and blocks on the verdict
// while the run stays parked server-side. ok is false once stdin ends:
// returning then drops the stream, which cancels the run and the call.
func askApproval(kbd *bufio.Scanner, ev sseEvent) (approvalDecision, bool) {
	fmt.Printf("%s┌ approval required: %s (%s) %s%s\n", yellow, ev.Name, ev.Permission, ev.CallID, reset)
	fmt.Printf("│ %s\n", indentJSON(ev.Arguments))
	fmt.Printf("%s└ [y] allow  [n] deny  [a] always allow  [d] always deny%s (a reason may follow)\n", yellow, reset)
	for {
		fmt.Print("approval> ")
		if !kbd.Scan() {
			return approvalDecision{}, false
		}
		if dec, ok := parseVerdict(kbd.Text()); ok {
			return dec, true
		}
		fmt.Println("answer y, n, a or d")
	}
}

// indentJSON pretty-prints the call's arguments under the card's border.
func indentJSON(args string) string {
	var b bytes.Buffer
	if json.Indent(&b, []byte(args), "", "  ") != nil {
		return strings.ReplaceAll(args, "\n", "\n│ ")
	}
	return strings.ReplaceAll(b.String(), "\n", "\n│ ")
}

// resolve posts the verdict for callID; the parked run resumes on the
// stream that stays open behind the card.
func resolve(base, agentID, callID string, dec approvalDecision) error {
	body, _ := json.Marshal(dec)
	resp, err := http.Post(base+"/api/agents/"+agentID+"/approvals/"+url.PathEscape(callID),
		"application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, b)
	}
	return nil
}
