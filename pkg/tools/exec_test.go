package tools

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
)

// stubTool records the raw arguments it receives and replays a canned
// outcome; args is buffered so asynchronous runs never block.
type stubTool struct {
	def  ai.Tool
	out  string
	err  error
	args chan string
}

func (s stubTool) Definition() ai.Tool { return s.def }

func (s stubTool) Execute(_ context.Context, args string) (string, error) {
	if s.args != nil {
		s.args <- args
	}
	return s.out, s.err
}

func stubDef(name string) ai.Tool {
	return ai.Tool{
		Name:        name,
		Description: "test stub",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"command": map[string]any{"type": "string"},
			},
			"required":             []string{"command"},
			"additionalProperties": false,
		},
	}
}

func registerStub(t *testing.T, name, out string, err error) stubTool {
	t.Helper()
	stub := stubTool{def: stubDef(name), out: out, err: err, args: make(chan string, 1)}
	Register(stub)
	return stub
}

// TestRunSync: a call without the async flag executes synchronously, the
// tool sees the arguments with the reserved knob stripped, and the output
// is returned as the ToolResult.
func TestRunSync(t *testing.T) {
	stub := registerStub(t, "stub_sync", "hello", nil)
	ex := NewExecutor(bus.New(), "ag1")
	defer ex.b.Close()

	res := ex.Run(context.Background(), ai.ToolCall{
		CallID: "c1", Name: "stub_sync",
		Arguments: `{"command": "ls", "async": false}`,
	})
	if res.CallID != "c1" || res.Output != "hello" {
		t.Errorf("ToolResult = %#v, want CallID c1 with output %q", res, "hello")
	}
	select {
	case got := <-stub.args:
		var args map[string]any
		if err := json.Unmarshal([]byte(got), &args); err != nil {
			t.Fatalf("tool received malformed args: %v", err)
		}
		if _, ok := args[AsyncParam]; ok {
			t.Errorf("tool received reserved %q argument: %s", AsyncParam, got)
		}
		if args["command"] != "ls" {
			t.Errorf("tool args command = %v, want %q", args["command"], "ls")
		}
	default:
		t.Error("tool was not executed")
	}
}

// TestRunAsync: a call with the async flag returns a placeholder carrying
// the invocation ID immediately; the background run then publishes a
// completion event correlated by CallID and InvocationID.
func TestRunAsync(t *testing.T) {
	b := bus.New()
	defer b.Close()

	registerStub(t, "stub_async", "world", nil)
	ex := NewExecutor(b, "ag1")

	completed := make(chan Completed, 1)
	bus.Subscribe(b, string(EventCompleted), func(_ context.Context, e bus.Event[Completed]) error {
		completed <- e.Payload
		return nil
	})

	res := ex.Run(context.Background(), ai.ToolCall{
		CallID: "c2", Name: "stub_async",
		Arguments: `{"command": "sleep", "async": true}`,
	})
	if !strings.Contains(res.Output, "inv_") {
		t.Fatalf("placeholder output %q carries no invocation ID", res.Output)
	}

	select {
	case c := <-completed:
		if c.CallID != "c2" || c.Name != "stub_async" {
			t.Errorf("Completed = %#v, want CallID c2, Name stub_async", c)
		}
		if c.Output != "world" || c.Failed {
			t.Errorf("Completed output = %q (failed %v), want %q", c.Output, c.Failed, "world")
		}
		if !strings.Contains(res.Output, c.InvocationID) {
			t.Errorf("placeholder %q does not reference completion invocation %q", res.Output, c.InvocationID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no completion event within 2s")
	}
}

// TestAsyncPlaceholderRoundTrip: the placeholder format has one producer
// and one parser; anything else — plain outputs, malformed IDs — is not a
// placeholder.
func TestAsyncPlaceholderRoundTrip(t *testing.T) {
	id := newInvocationID()
	out := AsyncPlaceholderOutput(id)
	if got, ok := AsyncPlaceholderInvocation(out); !ok || got != id {
		t.Errorf("AsyncPlaceholderInvocation(%q) = %q, %v; want %q, true", out, got, ok, id)
	}
	for _, not := range []string{
		"", "hello world",
		"async invocation  accepted; the result will arrive as a notification message",
		"async invocation inv_x accepted",
		"async invocation inv_x accepted; the result will arrive as a notification message and more",
	} {
		if _, ok := AsyncPlaceholderInvocation(not); ok {
			t.Errorf("AsyncPlaceholderInvocation(%q) accepted a non-placeholder", not)
		}
	}
}

// TestRunTruncatesOversizedOutput: an output above the view limit comes
// back as the truncation stub naming the tool and call ID, the full text is
// stored for expand_tool_result, and outputs within the limit pass through
// with nothing stored.
func TestRunTruncatesOversizedOutput(t *testing.T) {
	registerStub(t, "stub_huge", strings.Repeat("x", OutputViewLimit+1), nil)
	ex := NewExecutor(bus.New(), "ag1")
	defer ex.b.Close()

	res := ex.Run(context.Background(), ai.ToolCall{
		CallID: "c_big", Name: "stub_huge", Arguments: `{"command": "dump"}`,
	})
	if !strings.Contains(res.Output, "stub_huge") || !strings.Contains(res.Output, `"c_big"`) {
		t.Errorf("truncated output %q lacks the stub tool/call_id mention", res.Output)
	}
	if strings.Contains(res.Output, strings.Repeat("x", OutputViewLimit)) {
		t.Error("truncated output leaked the full body")
	}
	full, ok := LoadToolOutput("c_big")
	if !ok || len(full) != OutputViewLimit+1 {
		t.Errorf("stored output = %d bytes (found %v), want the full %d bytes", len(full), ok, OutputViewLimit+1)
	}

	// Within the limit: passthrough, nothing stored.
	registerStub(t, "stub_small", "small", nil)
	res = ex.Run(context.Background(), ai.ToolCall{
		CallID: "c_small", Name: "stub_small", Arguments: `{"command": "ls"}`,
	})
	if res.Output != "small" {
		t.Errorf("small output = %q, want passthrough", res.Output)
	}
	if _, ok := LoadToolOutput("c_small"); ok {
		t.Error("untruncated output must not be stored")
	}
}

// TestRunAsyncTruncatesOutput: the asynchronous completion carries the
// truncation stub (not the full body), which is stored for expansion.
func TestRunAsyncTruncatesOutput(t *testing.T) {
	b := bus.New()
	defer b.Close()

	registerStub(t, "stub_async_huge", strings.Repeat("y", OutputViewLimit+10), nil)
	ex := NewExecutor(b, "ag1")

	completed := make(chan Completed, 1)
	bus.Subscribe(b, string(EventCompleted), func(_ context.Context, e bus.Event[Completed]) error {
		completed <- e.Payload
		return nil
	})

	ex.Run(context.Background(), ai.ToolCall{
		CallID: "c4", Name: "stub_async_huge",
		Arguments: `{"command": "dump", "async": true}`,
	})

	select {
	case c := <-completed:
		if c.Failed {
			t.Fatalf("unexpected failure: %s", c.Output)
		}
		if strings.Contains(c.Output, strings.Repeat("y", OutputViewLimit)) {
			t.Error("completion leaked the full body")
		}
		if !strings.Contains(c.Output, "stub_async_huge") {
			t.Errorf("completion output %q lacks the truncation stub", c.Output)
		}
		full, ok := LoadToolOutput("c4")
		if !ok || len(full) != OutputViewLimit+10 {
			t.Errorf("stored output = %d bytes (found %v), want the full %d bytes", len(full), ok, OutputViewLimit+10)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no completion event within 2s")
	}
}

// TestRunAsyncFailure: a failing background run still completes the
// invocation, reporting the error text with Failed set.
func TestRunAsyncFailure(t *testing.T) {
	b := bus.New()
	defer b.Close()

	registerStub(t, "stub_fail", "", errors.New("boom"))
	ex := NewExecutor(b, "ag1")

	completed := make(chan Completed, 1)
	bus.Subscribe(b, string(EventCompleted), func(_ context.Context, e bus.Event[Completed]) error {
		completed <- e.Payload
		return nil
	})

	ex.Run(context.Background(), ai.ToolCall{
		CallID: "c3", Name: "stub_fail",
		Arguments: `{"command": "x", "async": true}`,
	})
	select {
	case c := <-completed:
		if !c.Failed || !strings.Contains(c.Output, "boom") {
			t.Errorf("Completed = %#v, want failed with %q in output", c, "boom")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no completion event within 2s")
	}
}

// TestRunValidation: malformed and schema-violating arguments are rejected
// before dispatch — the tool never runs and the ToolResult reports the
// failure; the model still gets a result for its call.
func TestRunValidation(t *testing.T) {
	stub := registerStub(t, "stub_validate", "ok", nil)
	ex := NewExecutor(bus.New(), "ag1")
	defer ex.b.Close()

	cases := map[string]string{
		"missing required": `{"async": true}`,
		"unknown field":    `{"command": "ls", "bogus": 1}`,
		"malformed JSON":   `{"command":`,
		"unknown tool":     `{}`,
	}
	names := map[string]string{"unknown tool": "no_such_tool"}
	for label, args := range cases {
		name := "stub_validate"
		if n, ok := names[label]; ok {
			name = n
		}
		res := ex.Run(context.Background(), ai.ToolCall{CallID: "cv", Name: name, Arguments: args})
		if !strings.HasPrefix(res.Output, "error:") {
			t.Errorf("%s: output = %q, want an error report", label, res.Output)
		}
		if res.CallID != "cv" {
			t.Errorf("%s: CallID = %q, want cv", label, res.CallID)
		}
	}
	select {
	case got := <-stub.args:
		t.Errorf("tool executed despite invalid arguments: %s", got)
	default:
	}
}

// TestDefinitionsInjectAsync: every registered tool's model-facing
// definition carries the async knob, and the tool's own declaration is
// never mutated.
func TestDefinitionsInjectAsync(t *testing.T) {
	stub := registerStub(t, "stub_defs", "", nil)
	for _, def := range Definitions() {
		if def.Name != "stub_defs" {
			continue
		}
		props, _ := def.Parameters["properties"].(map[string]any)
		if _, ok := props[AsyncParam]; !ok {
			t.Errorf("definition %q lacks the injected %q parameter", def.Name, AsyncParam)
		}
	}
	props, _ := stub.def.Parameters["properties"].(map[string]any)
	if _, ok := props[AsyncParam]; ok {
		t.Error("tool's own declaration was mutated")
	}
}

// TestCompletedMessage: the completion payload projects onto a
// notification message — distinct from user input agent-side.
func TestCompletedMessage(t *testing.T) {
	c := Completed{InvocationID: "inv_1", CallID: "c1", Name: "bash", Output: "done"}
	msg := c.Message()
	if msg.Role != ai.RoleNotification {
		t.Errorf("role = %q, want %q", msg.Role, ai.RoleNotification)
	}
	if want := "async tool result arrived: bash (invocation inv_1)\ndone"; msg.Content != want {
		t.Errorf("content = %q, want %q", msg.Content, want)
	}
	c.Failed = true
	c.Output = "boom"
	if want := "async tool result arrived: bash (invocation inv_1) failed\nboom"; c.Message().Content != want {
		t.Errorf("failed content = %q, want %q", c.Message().Content, want)
	}
}
