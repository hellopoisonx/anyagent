package meta

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
	_ "anyagent/pkg/resource/builtin"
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
	if _, err := bus.Subscribe(context.Background(), b, string(tools.EventCompleted), func(_ context.Context, e bus.Event[tools.Completed]) error {
		completed <- e.Payload
		return nil
	}); err != nil {
		t.Fatalf("Subscribe completed: %v", err)
	}

	res := ex.Run(context.Background(), ai.ToolCall{
		CallID: "c1", Name: "bash",
		Arguments: `{"command": "echo async-ok", "async": true}`,
	})
	if !res.IsAsync() || !strings.Contains(res.Result.Output, res.AsyncInvocationID) {
		t.Fatalf("async RunResult = %+v, want invocation ID", res)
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
	if !strings.Contains(res.Result.Output, "sync-ok") {
		t.Errorf("output = %q, want the command output", res.Result.Output)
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
	got := strings.TrimSpace(res.Result.Output)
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
	agCtx := resource.WithScope(context.Background(), resource.Scope{Bus: b, AgentID: "ag1"})
	tools.StoreManifestContext(agCtx, tools.Manifest{
		ID:         "call_page",
		CallID:     "call_page",
		Status:     tools.ManifestCompleted,
		TotalBytes: len(full),
		Truncated:  true,
		Output:     full,
	})
	ex := tools.NewExecutor(b, "", "ag1")

	page := func(args string) string {
		res := ex.Run(context.Background(), ai.ToolCall{
			CallID: "c_exp", Name: "expand_tool_result", Arguments: args,
		})
		if strings.HasPrefix(res.Result.Output, "error:") {
			t.Fatalf("expand failed: %s", res.Result.Output)
		}
		return res.Result.Output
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
	if !strings.Contains(res.Result.Output, "no stored output") {
		t.Errorf("unknown call_id = %q, want an error", res.Result.Output)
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
		if !strings.Contains(res.Result.Output, tc.want) {
			t.Errorf("%s(%s) = %q, want substring %q", tc.tool, tc.args, res.Result.Output, tc.want)
		}
	}
}

func TestExpandToolResultRunningAndTenantIsolation(t *testing.T) {
	bA := bus.New()
	defer bA.Close()
	bB := bus.New()
	defer bB.Close()

	exA := tools.NewExecutor(bA, "tenant-meta-a", "ag1")
	exB := tools.NewExecutor(bB, "tenant-meta-b", "ag1")

	ctxA := resource.WithScope(context.Background(), resource.Scope{
		Bus:      bA,
		TenantID: "tenant-meta-a",
		AgentID:  "ag1",
	})
	tools.StoreManifestContext(ctxA, tools.Manifest{
		ID:     "inv_running_a",
		Tool:   "bash",
		Status: tools.ManifestRunning,
	})
	tools.StoreManifestContext(ctxA, tools.Manifest{
		ID:     "call_secret_a",
		Tool:   "read",
		Status: tools.ManifestCompleted,
		Output: "top-secret-alpha",
	})

	// Owner sees running status directly without paging header.
	runRes := exA.Run(context.Background(), ai.ToolCall{
		CallID: "ce_run", Name: "expand_tool_result", Arguments: `{"call_id":"inv_running_a"}`,
	})
	if !strings.Contains(runRes.Result.Output, "status=running") {
		t.Errorf("running expand output = %q, want status=running", runRes.Result.Output)
	}

	// Owner reads and greps its own completed manifest.
	ownExp := exA.Run(context.Background(), ai.ToolCall{
		CallID: "ce_own", Name: "expand_tool_result", Arguments: `{"call_id":"call_secret_a"}`,
	})
	if !strings.Contains(ownExp.Result.Output, "top-secret-alpha") {
		t.Errorf("owner expand output = %q, want top-secret-alpha", ownExp.Result.Output)
	}

	// Another tenant cannot expand, read, or grep tenant A's manifest.
	for _, tc := range []struct {
		tool string
		args string
	}{
		{"expand_tool_result", `{"call_id":"call_secret_a"}`},
		{"expand_tool_result", `{"call_id":"inv_running_a"}`},
		{"read", `{"path":"manifest://call_secret_a"}`},
		{"grep", `{"path":"manifest://call_secret_a","pattern":"secret"}`},
	} {
		res := exB.Run(context.Background(), ai.ToolCall{CallID: "c_iso", Name: tc.tool, Arguments: tc.args})
		if !strings.HasPrefix(res.Result.Output, "error:") {
			t.Errorf("cross-tenant %s(%s) = %q, want error", tc.tool, tc.args, res.Result.Output)
		}
	}
}

func TestMetaToolsValidationErrors(t *testing.T) {
	b := bus.New()
	defer b.Close()
	ex := tools.NewExecutor(b, "", "ag_val")

	cases := []struct {
		tool string
		args string
	}{
		{"bash", `{"command":""}`},
		{"read", `{"path":""}`},
		{"write", `{"path":"","content":"x"}`},
		{"edit", `{"path":"","old":"a","new":"b"}`},
		{"edit", `{"path":"a.txt","old":"","new":"b"}`},
		{"glob", `{"pattern":""}`},
		{"grep", `{"pattern":""}`},
		{"expand_tool_result", `{"call_id":""}`},
		{"read", `{"path":"a.txt","offset":1.5}`},
		{"expand_tool_result", `{"call_id":"x","offset":1.5}`},
	}
	for _, tc := range cases {
		res := ex.Run(context.Background(), ai.ToolCall{CallID: "cv", Name: tc.tool, Arguments: tc.args})
		if !strings.HasPrefix(res.Result.Output, "error:") {
			t.Errorf("%s(%s) = %q, want error", tc.tool, tc.args, res.Result.Output)
		}
	}
}

func TestMetaToolsResourceLinks(t *testing.T) {
	b := bus.New()
	defer b.Close()
	dir := t.TempDir()
	ctx := resource.WithWorkspace(context.Background(), dir)
	ex := tools.NewExecutor(b, "", "agt-tool")

	wFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "cw1",
		Name:      "write",
		Arguments: `{"path": "file://hello.txt", "content": "alpha\nbeta\ngamma"}`,
	})
	if strings.HasPrefix(wFile.Result.Output, "error:") {
		t.Fatalf("write file:// failed: %s", wFile.Result.Output)
	}

	rFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "cr1",
		Name:      "read",
		Arguments: `{"path": "file://hello.txt", "offset": 2, "limit": 1}`,
	})
	if rFile.Result.Output != "beta" {
		t.Fatalf("read file:// = %q, want %q", rFile.Result.Output, "beta")
	}

	wAgent := ex.Run(ctx, ai.ToolCall{
		CallID:    "cw2",
		Name:      "write",
		Arguments: `{"path": "agent://agt-peer/sync", "content": "hello peer"}`,
	})
	if strings.HasPrefix(wAgent.Result.Output, "error:") {
		t.Fatalf("write agent:// failed: %s", wAgent.Result.Output)
	}

	rAgent := ex.Run(ctx, ai.ToolCall{
		CallID:    "cr2",
		Name:      "read",
		Arguments: `{"path": "agent://agt-peer/sync"}`,
	})
	if !strings.Contains(rAgent.Result.Output, "hello peer") {
		t.Fatalf("read agent:// = %q, want message body", rAgent.Result.Output)
	}

	agCtx := resource.WithScope(context.Background(), resource.Scope{Bus: b, AgentID: "agt-tool"})
	tools.StoreManifestContext(agCtx, tools.Manifest{
		ID:         "call_meta_m",
		CallID:     "call_meta_m",
		Status:     tools.ManifestCompleted,
		TotalBytes: len("abcdefghij"),
		Truncated:  true,
		Output:     "abcdefghij",
	})
	rManifest := ex.Run(ctx, ai.ToolCall{
		CallID:    "cr3",
		Name:      "read",
		Arguments: `{"path": "manifest://call_meta_m", "offset": 2, "limit": 4}`,
	})
	if rManifest.Result.Output != "cdef" {
		t.Fatalf("read manifest:// = %q, want cdef", rManifest.Result.Output)
	}

	exp := ex.Run(ctx, ai.ToolCall{
		CallID:    "ce1",
		Name:      "expand_tool_result",
		Arguments: `{"call_id": "manifest://call_meta_m", "offset": 0, "limit": 5}`,
	})
	if !strings.Contains(exp.Result.Output, "abcde") {
		t.Fatalf("expand_tool_result manifest:// = %q, want abcde", exp.Result.Output)
	}

	eFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "ced1",
		Name:      "edit",
		Arguments: `{"path": "file://hello.txt", "old": "beta", "new": "BETA"}`,
	})
	if strings.HasPrefix(eFile.Result.Output, "error:") {
		t.Fatalf("edit file:// failed: %s", eFile.Result.Output)
	}
	if got := ex.Run(ctx, ai.ToolCall{CallID: "cr4", Name: "read", Arguments: `{"path": "hello.txt"}`}).Result.Output; got != "alpha\nBETA\ngamma" {
		t.Fatalf("read plain path after edit = %q, want updated content", got)
	}

	if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "sub", "item.go"), []byte("package sub\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "cg1",
		Name:      "glob",
		Arguments: `{"pattern": "**/*.go", "path": "file://."}`,
	})
	if gFile.Result.Output != "sub/item.go" {
		t.Fatalf("glob file://. = %q, want sub/item.go", gFile.Result.Output)
	}

	grepFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "cgr1",
		Name:      "grep",
		Arguments: `{"pattern": "beta", "path": "file://hello.txt", "ignore_case": true}`,
	})
	if !strings.Contains(grepFile.Result.Output, ":2:BETA") {
		t.Fatalf("grep file:// = %q, want line 2 BETA", grepFile.Result.Output)
	}

	tools.StoreManifestContext(agCtx, tools.Manifest{
		ID:     "call_grep_m",
		CallID: "call_grep_m",
		Status: tools.ManifestCompleted,
		Output: "line one\nneedle here\nline three",
	})
	grepManifest := ex.Run(ctx, ai.ToolCall{
		CallID:    "cgr2",
		Name:      "grep",
		Arguments: `{"pattern": "needle", "path": "manifest://call_grep_m"}`,
	})
	if grepManifest.Result.Output != "manifest://call_grep_m:2:needle here" {
		t.Fatalf("grep manifest:// = %q", grepManifest.Result.Output)
	}

	grepAgent := ex.Run(ctx, ai.ToolCall{
		CallID:    "cgr3",
		Name:      "grep",
		Arguments: `{"pattern": "peer", "path": "agent://agt-peer/sync"}`,
	})
	if !strings.Contains(grepAgent.Result.Output, "agent://agt-peer/sync:1:") || !strings.Contains(grepAgent.Result.Output, "hello peer") {
		t.Fatalf("grep agent:// = %q", grepAgent.Result.Output)
	}

	bFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "cb1",
		Name:      "bash",
		Arguments: `{"command": "pwd", "cwd": "file://sub"}`,
	})
	wantSub, _ := filepath.EvalSymlinks(filepath.Join(dir, "sub"))
	gotSub, _ := filepath.EvalSymlinks(strings.TrimSpace(bFile.Result.Output))
	if gotSub != wantSub {
		t.Fatalf("bash cwd=file://sub pwd = %q, want %q", gotSub, wantSub)
	}

	expFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "ce2",
		Name:      "expand_tool_result",
		Arguments: `{"call_id": "file://hello.txt", "offset": 6, "limit": 4}`,
	})
	if !strings.Contains(expFile.Result.Output, "BETA") {
		t.Fatalf("expand_tool_result file:// = %q, want BETA", expFile.Result.Output)
	}

	if badEdit := ex.Run(ctx, ai.ToolCall{
		CallID:    "ced_bad",
		Name:      "edit",
		Arguments: `{"path": "agent://agt-peer/sync", "old": "hello", "new": "hi"}`,
	}); !strings.Contains(badEdit.Result.Output, "not supported") {
		t.Errorf("edit agent:// = %q, want unsupported error", badEdit.Result.Output)
	}
	if badExec := ex.Run(ctx, ai.ToolCall{
		CallID:    "cb_bad",
		Name:      "bash",
		Arguments: `{"command": "echo hi", "cwd": "time://+1m"}`,
	}); !strings.Contains(badExec.Result.Output, "not supported") {
		t.Errorf("bash time:// = %q, want unsupported error", badExec.Result.Output)
	}

	if esc := ex.Run(ctx, ai.ToolCall{
		CallID:    "ced_esc",
		Name:      "edit",
		Arguments: `{"path": "../outside.txt", "old": "a", "new": "b"}`,
	}); !strings.Contains(esc.Result.Output, "escapes workspace") {
		t.Errorf("edit escaping workspace = %q, want escape error", esc.Result.Output)
	}
}
