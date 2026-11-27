package tools

import (
	"fmt"
	"sync"
	"time"
	"unicode/utf8"

	"anyagent/pkg/agent/prompts"
)

const (
	OutputViewLimit = 8192
	OutputHeadBytes = 400
)

const maxStoredOutputs = 512

const (
	ManifestRunning   = "running"
	ManifestCompleted = "completed"
	ManifestFailed    = "failed"
)

type Manifest struct {
	ID           string    `json:"id"`
	CallID       string    `json:"callID,omitempty"`
	InvocationID string    `json:"invocationID,omitempty"`
	Tool         string    `json:"tool,omitempty"`
	Status       string    `json:"status"`
	TotalBytes   int       `json:"totalBytes"`
	Truncated    bool      `json:"truncated"`
	Output       string    `json:"output,omitempty"`
	UpdatedAt    time.Time `json:"updatedAt"`
}

var (
	resultsMu    sync.Mutex
	manifests    = map[string]Manifest{}
	resultsOrder []string
)

func StoreManifest(m Manifest) {
	if m.ID == "" {
		return
	}
	if m.UpdatedAt.IsZero() {
		m.UpdatedAt = time.Now().UTC()
	}
	if m.TotalBytes == 0 && m.Output != "" {
		m.TotalBytes = len(m.Output)
	}
	resultsMu.Lock()
	defer resultsMu.Unlock()
	if _, dup := manifests[m.ID]; !dup {
		resultsOrder = append(resultsOrder, m.ID)
		for len(resultsOrder) > maxStoredOutputs {
			delete(manifests, resultsOrder[0])
			resultsOrder = resultsOrder[1:]
		}
	}
	manifests[m.ID] = m
}

func LoadManifest(id string) (Manifest, bool) {
	resultsMu.Lock()
	defer resultsMu.Unlock()
	m, ok := manifests[id]
	return m, ok
}

func StoreToolOutput(callID, output string) {
	if callID == "" || output == "" {
		return
	}
	StoreManifest(Manifest{
		ID:         callID,
		CallID:     callID,
		Status:     ManifestCompleted,
		TotalBytes: len(output),
		Truncated:  true,
		Output:     output,
	})
}

func LoadToolOutput(callID string) (string, bool) {
	m, ok := LoadManifest(callID)
	if !ok || m.Output == "" {
		return "", false
	}
	return m.Output, true
}

// truncateOutput shapes one tool output for the model: outputs within the
// view limit pass through unchanged; larger ones are stored in full and
// replaced by the rendered truncation stub naming the tool and call ID.
// A render failure (a programming error — missing template var) falls back
// to a plain notice, since every tool_call still needs its tool_result.
func truncateOutput(callID, toolName, out string) string {
	if len(out) <= OutputViewLimit {
		return out
	}
	StoreManifest(Manifest{
		ID:         callID,
		CallID:     callID,
		Tool:       toolName,
		Status:     ManifestCompleted,
		TotalBytes: len(out),
		Truncated:  true,
		Output:     out,
	})
	head := outputHead(out)
	stub, err := prompts.Dynamic("truncate_stub", map[string]any{
		"Total":   len(out),
		"Limit":   OutputViewLimit,
		"Preview": OutputHeadBytes,
		"Head":    head,
		"Tool":    toolName,
		"CallID":  callID,
	})
	if err != nil {
		return fmt.Sprintf("[tool_result truncated: %d bytes; call %s with call_id %q to page through it]",
			len(out), "expand_tool_result", callID)
	}
	return stub
}

// outputHead cuts the stub preview at OutputHeadBytes without splitting a
// trailing UTF-8 rune.
func outputHead(out string) string {
	n := OutputHeadBytes
	if n > len(out) {
		n = len(out)
	}
	for n < len(out) && !utf8.RuneStart(out[n]) {
		n++
	}
	return out[:n]
}
