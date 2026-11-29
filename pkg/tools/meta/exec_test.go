package meta

import (
	"context"
	"strings"
	"testing"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/tools"
)

// TestBashAsyncThroughExecutor: the registry-injected async knob passes
// schema validation, is stripped before the tool's own strict argument
// decoding, and the background run reports the command output through the
// completion event.
func TestBashAsyncThroughExecutor(t *testing.T) {
	b := bus.New()
	defer b.Close()

	ex := tools.NewExecutor(b, "", "ag1")
	completed := make(chan tools.Completed, 1)
	bus.Subscribe(b, string(tools.EventCompleted), func(_ context.Context, e bus.Event[tools.Completed]) error {
		completed <- e.Payload
		return nil
	})

	res := ex.Run(context.Background(), ai.ToolCall{
		CallID: "c1", Name: "bash",
		Arguments: `{"command": "echo async-ok", "async": true}`,
	})
	if !strings.Contains(res.Output, "inv_") {
		t.Fatalf("placeholder output %q carries no invocation ID", res.Output)
	}

	select {
	case c := <-completed:
		if c.Failed {
			t.Fatalf("async bash run failed: %s", c.Output)
		}
		if !strings.Contains(c.Output, "async-ok") {
			t.Errorf("completion output %q lacks the command output", c.Output)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no completion event within 2s")
	}
}

// TestBashSyncThroughExecutor: without the async flag the executor runs
// bash synchronously and returns the command output directly.
func TestBashSyncThroughExecutor(t *testing.T) {
	b := bus.New()
	defer b.Close()

	ex := tools.NewExecutor(b, "", "ag1")

	res := ex.Run(context.Background(), ai.ToolCall{
		CallID: "c2", Name: "bash",
		Arguments: `{"command": "echo sync-ok"}`,
	})
	if !strings.Contains(res.Output, "sync-ok") {
		t.Errorf("output = %q, want the command output", res.Output)
	}
}

// TestExpandToolResult: a stored oversized output pages by byte window —
// default and explicit pages, the continuation hint, and the unknown
// call_id error. The executor path also proves schema validation accepts
// the arguments the model would produce.
func TestExpandToolResult(t *testing.T) {
	b := bus.New()
	defer b.Close()

	full := strings.Repeat("ab", 6000) // 12000 bytes
	tools.StoreToolOutput("call_page", full)
	ex := tools.NewExecutor(b, "", "ag1")

	page := func(args string) string {
		res := ex.Run(context.Background(), ai.ToolCall{
			CallID: "c_exp", Name: "expand_tool_result", Arguments: args,
		})
		if strings.HasPrefix(res.Output, "error:") {
			t.Fatalf("expand failed: %s", res.Output)
		}
		return res.Output
	}

	first := page(`{"call_id": "call_page"}`)
	if !strings.Contains(first, "bytes 0-4095 of 12000") || !strings.Contains(first, strings.Repeat("ab", 100)) {
		t.Errorf("default page wrong:\n%.120s", first)
	}
	if !strings.Contains(first, "offset 4096") {
		t.Errorf("default page lacks the continuation hint:\n%.120s", first)
	}

	second := page(`{"call_id": "call_page", "offset": 4096, "limit": 16384}`)
	if !strings.Contains(second, "bytes 4096-11999 of 12000") {
		t.Errorf("explicit page wrong:\n%.120s", second)
	}
	if strings.Contains(second, "bytes remain") {
		t.Errorf("final page must not hint at more bytes:\n%.120s", second)
	}

	res := ex.Run(context.Background(), ai.ToolCall{
		CallID: "c_exp", Name: "expand_tool_result", Arguments: `{"call_id": "call_nope"}`,
	})
	if !strings.Contains(res.Output, "no stored output") {
		t.Errorf("unknown call_id = %q, want an error", res.Output)
	}
}
