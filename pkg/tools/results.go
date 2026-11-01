package tools

import (
	"fmt"
	"sync"
	"unicode/utf8"

	"anyagent/pkg/agent/prompts"
)

// Output view limits: a tool result above the view limit is replaced by a
// truncation stub (see dynamic/truncate_stub.md) whose head preview and
// stored full output let the model page through it with the
// expand_tool_result tool. The stub itself stays far below the limit.
const (
	OutputViewLimit = 8192 // bytes of tool output shown to the model
	OutputHeadBytes = 400  // preview bytes carried in the stub
)

// maxStoredOutputs bounds the truncation store: oldest entries evict FIFO
// once the cap is hit. One stored output can reach the per-tool output caps
// (64 KiB bash, 256 KiB read), so the cap keeps the worst case bounded.
const maxStoredOutputs = 512

// storedOutput is one full tool output kept for expand_tool_result, keyed
// by the model's tool_call ID. Call IDs are provider-generated per session;
// two concurrent agents reusing one call ID is not guarded against — the
// newer output wins.
type storedOutput struct {
	output string
}

var (
	resultsMu    sync.Mutex
	results      = map[string]storedOutput{}
	resultsOrder []string // FIFO eviction order
)

// StoreToolOutput keeps the full text of one truncated tool result so the
// model can page through it via expand_tool_result.
func StoreToolOutput(callID, output string) {
	if callID == "" || output == "" {
		return
	}
	resultsMu.Lock()
	defer resultsMu.Unlock()
	if _, dup := results[callID]; !dup {
		resultsOrder = append(resultsOrder, callID)
		for len(resultsOrder) > maxStoredOutputs {
			delete(results, resultsOrder[0])
			resultsOrder = resultsOrder[1:]
		}
	}
	results[callID] = storedOutput{output: output}
}

// LoadToolOutput returns the full output stored for callID.
func LoadToolOutput(callID string) (string, bool) {
	resultsMu.Lock()
	defer resultsMu.Unlock()
	e, ok := results[callID]
	return e.output, ok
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
	StoreToolOutput(callID, out)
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
