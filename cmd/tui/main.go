// Command tui is a minimal terminal client for a running anyagent backend
// (cmd/anyagent). It depends only on the stdlib and pkg/webproto wire types:
// it creates one agent over REST, then loops reading lines from stdin and
// streaming each run's SSE events to the terminal. A tool call the backend
// holds for approval prints a card and the run resumes once the verdict is
// posted.
//
// Environment:
//
//	ANYAGENT_URL           backend base URL (default "http://127.0.0.1:8080")
//	ANYAGENT_AUTH_TOKEN    optional Bearer token for authenticated backends
//	ANYAGENT_TENANT        optional X-Anyagent-Tenant header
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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"

	"anyagent/pkg/webproto"
)

func envOr(getenv func(string) string, key, def string) string {
	if v := getenv(key); v != "" {
		return v
	}
	return def
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "tui: "+format+"\n", args...)
	os.Exit(1)
}

const (
	dim    = "\x1b[2m"
	red    = "\x1b[31m"
	yellow = "\x1b[33m"
	bold   = "\x1b[1m"
	reset  = "\x1b[0m"
)

type tuiClient struct {
	base      string
	authToken string
	tenantID  string
	http      *http.Client
	out       io.Writer
}

func (c *tuiClient) writer() io.Writer {
	if c.out != nil {
		return c.out
	}
	return os.Stdout
}

func (c *tuiClient) postJSON(ctx context.Context, path string, payload any) (*http.Response, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.authToken)
	}
	if c.tenantID != "" {
		req.Header.Set("X-Anyagent-Tenant", c.tenantID)
	}
	return c.http.Do(req)
}

func parseApprovalMode(raw string) (webproto.ApprovalMode, error) {
	mode := webproto.ApprovalMode(strings.TrimSpace(raw))
	switch mode {
	case webproto.ApprovalYolo, webproto.ApprovalWrite, webproto.ApprovalReadOnly, webproto.ApprovalAsk:
		return mode, nil
	default:
		return "", fmt.Errorf("invalid ANYAGENT_APPROVAL_MODE %q (want yolo, write, read_only, or ask)", raw)
	}
}

func main() {
	if err := run(context.Background(), os.Getenv, os.Stdin, os.Stdout); err != nil {
		fail("%v", err)
	}
}

func run(ctx context.Context, getenv func(string) string, r io.Reader, out io.Writer) error {
	client := &tuiClient{
		base:      strings.TrimRight(envOr(getenv, "ANYAGENT_URL", "http://127.0.0.1:8080"), "/"),
		authToken: strings.TrimSpace(getenv("ANYAGENT_AUTH_TOKEN")),
		tenantID:  strings.TrimSpace(getenv("ANYAGENT_TENANT")),
		http:      http.DefaultClient,
		out:       out,
	}
	adapter := envOr(getenv, "ANYAGENT_ADAPTER", "deepseek")
	model := envOr(getenv, "ANYAGENT_MODEL", "deepseek-flash")
	mode, err := parseApprovalMode(envOr(getenv, "ANYAGENT_APPROVAL_MODE", string(webproto.ApprovalYolo)))
	if err != nil {
		return err
	}

	agentID, err := client.createAgent(ctx, adapter, model, getenv("DEEPSEEK_API_KEY"), mode)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "%s[%s]%s %s approval=%s; type a message, /agent shows the ID, /quit exits.\n",
		bold, agentID, reset, model, mode)

	in := bufio.NewScanner(r)
	for {
		fmt.Fprint(out, "you> ")
		if !in.Scan() {
			return in.Err()
		}
		line := strings.TrimSpace(in.Text())
		if line == "" {
			continue
		}
		switch line {
		case "/quit":
			fmt.Fprintln(out, "bye")
			return nil
		case "/agent":
			fmt.Fprintln(out, agentID)
			continue
		}
		if err := client.runTurn(ctx, in, agentID, line); err != nil {
			fmt.Fprintf(out, "%serror: %v%s\n", red, err, reset)
		}
	}
}

func (c *tuiClient) createAgent(ctx context.Context, adapter, model, apiKey string, approvalMode webproto.ApprovalMode) (string, error) {
	resp, err := c.postJSON(ctx, "/api/agents", webproto.SessionCreateRequest{
		Adapter:      adapter,
		Model:        model,
		APIKey:       apiKey,
		ApprovalMode: approvalMode,
	})
	if err != nil {
		return "", fmt.Errorf("create agent: %w (is the backend running at %s?)", err, c.base)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("create agent: HTTP %d: %s", resp.StatusCode, b)
	}
	var created webproto.SessionSummary
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		return "", fmt.Errorf("decode created agent: %w", err)
	}
	if created.ID == "" {
		return "", fmt.Errorf("decode created agent: missing session id")
	}
	return created.ID, nil
}

func (c *tuiClient) runTurn(ctx context.Context, kbd *bufio.Scanner, agentID, input string) error {
	resp, err := c.postJSON(ctx, "/api/agents/"+agentID+"/runs", webproto.RunRequest{Input: input})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, b)
	}

	out := c.writer()
	in := bufio.NewScanner(resp.Body)
	in.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for in.Scan() {
		line := in.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev webproto.RunEvent
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			return fmt.Errorf("decode event %q: %w", line, err)
		}
		render(out, ev)
		switch ev.Type {
		case webproto.KindApprovalRequired:
			dec, ok := askApproval(kbd, out, ev)
			if !ok {
				return fmt.Errorf("approval for %s abandoned: stdin closed", ev.Name)
			}
			if err := c.postApproval(ctx, agentID, ev.CallID, dec); err != nil {
				return fmt.Errorf("resolve approval: %w", err)
			}
		case webproto.KindDone, webproto.KindError:
			return nil
		}
	}
	return in.Err()
}

func render(out io.Writer, ev webproto.RunEvent) {
	switch ev.Type {
	case webproto.KindTurn:
		fmt.Fprintf(out, "%s-- turn %d --%s\n", dim, ev.Turn, reset)
	case webproto.KindReasoning:
		fmt.Fprintf(out, "%s%s%s", dim, ev.Delta, reset)
	case webproto.KindText:
		fmt.Fprint(out, ev.Delta)
	case webproto.KindToolCall:
		fmt.Fprintf(out, "\n%s[tool] %s(%s)%s\n", dim, ev.Name, ev.Arguments, reset)
	case webproto.KindToolResult:
		outStr := ev.Output
		if len(outStr) > 200 {
			outStr = outStr[:200] + "…"
		}
		fmt.Fprintf(out, "%s[result] %s%s\n", dim, strings.ReplaceAll(outStr, "\n", " "), reset)
	case webproto.KindApprovalResolved:
		verdict := "denied"
		if ev.Approved != nil && *ev.Approved {
			verdict = "approved"
		}
		if ev.Remember {
			verdict += " (remembered)"
		}
		fmt.Fprintf(out, "%s[approval] %s %s%s\n", dim, ev.Name, verdict, reset)
	case webproto.KindDone:
		fmt.Fprintf(out, "\n%s%s%s\n\n", bold, ev.Output, reset)
	case webproto.KindError:
		fmt.Fprintf(out, "\n%s%s%s\n\n", red, ev.Output, reset)
	}
}

// parseVerdict reads one card answer: y/n settle this call, a/d also
// remember the verdict for the tool; the rest of the line is the reason.
func parseVerdict(line string) (webproto.ApprovalDecision, bool) {
	f := strings.Fields(strings.ToLower(line))
	if len(f) == 0 {
		return webproto.ApprovalDecision{}, false
	}
	dec := webproto.ApprovalDecision{
		Approved: f[0] == "y" || f[0] == "a",
		Remember: f[0] == "a" || f[0] == "d",
		Reason:   strings.Join(f[1:], " "),
	}
	switch f[0] {
	case "y", "n", "a", "d":
		return dec, true
	}
	return webproto.ApprovalDecision{}, false
}

// askApproval prints the approval card for ev and blocks on the verdict
// while the run stays parked server-side. ok is false once stdin ends:
// returning then drops the stream, which cancels the run and the call.
func askApproval(kbd *bufio.Scanner, out io.Writer, ev webproto.RunEvent) (webproto.ApprovalDecision, bool) {
	fmt.Fprintf(out, "%s┌ approval required: %s (%s) %s%s\n", yellow, ev.Name, ev.Permission, ev.CallID, reset)
	fmt.Fprintf(out, "│ %s\n", indentJSON(ev.Arguments))
	fmt.Fprintf(out, "%s└ [y] allow  [n] deny  [a] always allow  [d] always deny%s (a reason may follow)\n", yellow, reset)
	for {
		fmt.Fprint(out, "approval> ")
		if !kbd.Scan() {
			return webproto.ApprovalDecision{}, false
		}
		if dec, ok := parseVerdict(kbd.Text()); ok {
			return dec, true
		}
		fmt.Fprintln(out, "answer y, n, a or d")
	}
}

func indentJSON(args string) string {
	var b bytes.Buffer
	if json.Indent(&b, []byte(args), "", "  ") != nil {
		return strings.ReplaceAll(args, "\n", "\n│ ")
	}
	return strings.ReplaceAll(b.String(), "\n", "\n│ ")
}

func (c *tuiClient) postApproval(ctx context.Context, agentID, callID string, dec webproto.ApprovalDecision) error {
	resp, err := c.postJSON(ctx, "/api/agents/"+agentID+"/approvals/"+url.PathEscape(callID), dec)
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
