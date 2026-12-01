package meta

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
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

func TestBashDefaultsCwdToWorkspace(t *testing.T) {
	b := bus.New()
	defer b.Close()

	ws := t.TempDir()
	ex := tools.NewExecutor(b, "", "ag1")
	res := ex.Run(resource.WithWorkspace(context.Background(), ws), ai.ToolCall{
		CallID: "c_ws", Name: "bash",
		Arguments: `{"command": "pwd"}`,
	})
	got := strings.TrimSpace(res.Output)
	want, _ := filepath.EvalSymlinks(ws)
	gotReal, _ := filepath.EvalSymlinks(got)
	if gotReal != want {
		t.Errorf("bash pwd = %q (%q), want workspace %q", got, gotReal, want)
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

type routeTestBackend struct {
	typ string
}

func (r routeTestBackend) Type() string { return r.typ }

func (r routeTestBackend) Resolve(_ context.Context, link resource.Link) (resource.Result, error) {
	return resource.Result{Link: link, Content: "custom-read:" + link.Path + ":" + link.Query.Get("limit")}, nil
}

func (r routeTestBackend) Write(_ context.Context, link resource.Link, content string) (resource.Result, error) {
	return resource.Result{Link: link, Content: "custom-write:" + link.Path + ":" + content}, nil
}

func (r routeTestBackend) Edit(_ context.Context, link resource.Link, req resource.EditRequest) (resource.Result, error) {
	return resource.Result{Link: link, Content: "custom-edit:" + link.Path + ":" + req.Old + "->" + req.New}, nil
}

func (r routeTestBackend) Glob(_ context.Context, link resource.Link, req resource.GlobRequest) (resource.Result, error) {
	return resource.Result{Link: link, Content: "custom-glob:" + link.Path + ":" + req.Pattern}, nil
}

func (r routeTestBackend) Grep(_ context.Context, link resource.Link, req resource.GrepRequest) (resource.Result, error) {
	return resource.Result{Link: link, Content: "custom-grep:" + link.Path + ":" + req.Pattern}, nil
}

func (r routeTestBackend) Exec(_ context.Context, link resource.Link, req resource.ExecRequest) (resource.Result, error) {
	return resource.Result{Link: link, Content: "custom-exec:" + link.Path + ":" + req.Command}, nil
}

// TestAllMetaToolsRouteCustomResourceURI verifies every built-in meta tool
// dispatches by <type>://<path> scheme to the registered resource backend.
func TestAllMetaToolsRouteCustomResourceURI(t *testing.T) {
	const scheme = "route_test_backend"
	if _, ok := resource.Lookup(scheme); !ok {
		resource.Register(routeTestBackend{typ: scheme})
	}

	b := bus.New()
	defer b.Close()
	ex := tools.NewExecutor(b, "", "ag_route")
	ctx := context.Background()

	cases := []struct {
		tool string
		args string
		want string
	}{
		{"read", `{"path":"route_test_backend://doc/1","limit":10}`, "custom-read:doc/1:10"},
		{"write", `{"path":"route_test_backend://doc/1","content":"hello"}`, "custom-write:doc/1:hello"},
		{"edit", `{"path":"route_test_backend://doc/1","old":"a","new":"b"}`, "custom-edit:doc/1:a->b"},
		{"glob", `{"path":"route_test_backend://tree","pattern":"**/*.txt"}`, "custom-glob:tree:**/*.txt"},
		{"grep", `{"path":"route_test_backend://tree","pattern":"needle"}`, "custom-grep:tree:needle"},
		{"bash", `{"command":"uname","cwd":"route_test_backend://vm/1"}`, "custom-exec:vm/1:uname"},
		{"expand_tool_result", `{"call_id":"route_test_backend://blob/9","offset":0,"limit":64}`, "custom-read:blob/9:"},
	}
	for _, tc := range cases {
		res := ex.Run(ctx, ai.ToolCall{CallID: "c_" + tc.tool, Name: tc.tool, Arguments: tc.args})
		if !strings.Contains(res.Output, tc.want) {
			t.Errorf("%s(%s) = %q, want substring %q", tc.tool, tc.args, res.Output, tc.want)
		}
	}
}
