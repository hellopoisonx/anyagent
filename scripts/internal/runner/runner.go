// Package runner provides shared HTTP/SSE client helpers for the offline smoke
// and real-provider E2E scripts in scripts/.
package runner

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"anyagent/pkg/webproto"
)

// RunSummary captures the events observed while streaming one /runs SSE cycle.
type RunSummary struct {
	Turns       int
	SawReadCall bool
	ToolArgs    string
	Texts       string
	Results     string
	DoneOutput  string
}

// MakeNote writes content to a temporary file matching pattern and returns its path.
func MakeNote(pattern, content string) (string, error) {
	f, err := os.CreateTemp("", pattern)
	if err != nil {
		return "", fmt.Errorf("temp note: %w", err)
	}
	if _, err := f.WriteString(content); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return "", fmt.Errorf("write temp note: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(f.Name())
		return "", fmt.Errorf("close temp note: %w", err)
	}
	return f.Name(), nil
}

// CreateAgent POSTs /api/agents and returns the newly created session ID.
func CreateAgent(client *http.Client, baseURL string, req webproto.SessionCreateRequest) (string, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	resp, err := client.Post(baseURL+"/api/agents", "application/json", bytes.NewReader(raw))
	if err != nil {
		return "", fmt.Errorf("POST /api/agents: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("create agent: status %d body %s", resp.StatusCode, body)
	}
	var created webproto.SessionSummary
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		return "", fmt.Errorf("decode created agent: %w", err)
	}
	if created.ID == "" {
		return "", fmt.Errorf("decode created agent: empty id")
	}
	return created.ID, nil
}

// DeleteAgent issues a best-effort DELETE /api/agents/:id cleanup request.
func DeleteAgent(client *http.Client, baseURL, agentID string) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodDelete, baseURL+"/api/agents/"+agentID, nil)
	if err != nil {
		return
	}
	if resp, err := client.Do(req); err == nil {
		_ = resp.Body.Close()
	}
}

// StreamRun POSTs /api/agents/:id/runs and parses every SSE event until EOF.
func StreamRun(client *http.Client, baseURL, agentID, input string, logOut io.Writer) (RunSummary, error) {
	raw, err := json.Marshal(webproto.RunRequest{Input: input})
	if err != nil {
		return RunSummary{}, err
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		baseURL+"/api/agents/"+agentID+"/runs", bytes.NewReader(raw))
	if err != nil {
		return RunSummary{}, fmt.Errorf("run request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return RunSummary{}, fmt.Errorf("run: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return RunSummary{}, fmt.Errorf("run: status %d body %s", resp.StatusCode, body)
	}
	return ParseRunStream(resp.Body, logOut)
}

// ParseRunStream decodes SSE data lines from r into a RunSummary, echoing each
// raw SSE data line to logOut when non-nil.
func ParseRunStream(r io.Reader, logOut io.Writer) (RunSummary, error) {
	var (
		sum            RunSummary
		texts, results strings.Builder
	)
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev webproto.RunEvent
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			return RunSummary{}, fmt.Errorf("bad SSE line %q: %w", line, err)
		}
		if logOut != nil {
			_, _ = fmt.Fprintln(logOut, "  "+line)
		}
		switch ev.Type {
		case webproto.KindTurn:
			sum.Turns++
		case webproto.KindText:
			texts.WriteString(ev.Delta)
		case webproto.KindToolCall:
			if ev.Name == "read" {
				sum.SawReadCall = true
				sum.ToolArgs = ev.Arguments
			}
		case webproto.KindToolResult:
			results.WriteString(ev.Output)
		case webproto.KindDone:
			sum.DoneOutput = ev.Output
		case webproto.KindError:
			return RunSummary{}, fmt.Errorf("stream error event: %s", ev.Output)
		}
	}
	if err := sc.Err(); err != nil {
		return RunSummary{}, err
	}
	sum.Texts = texts.String()
	sum.Results = results.String()
	return sum, nil
}
