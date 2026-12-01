package builtin_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr"
	"anyagent/pkg/resource"
	"anyagent/pkg/resource/builtin"
	"anyagent/pkg/tools"
	_ "anyagent/pkg/tools/meta"
)

func TestBuiltinsRegistered(t *testing.T) {
	got := resource.Types()
	for _, want := range []string{builtin.TypeAgent, builtin.TypeFile, builtin.TypeManifest, builtin.TypeTime} {
		if !slices.Contains(got, want) {
			t.Errorf("resource.Types() = %v, missing %q", got, want)
		}
	}
}

type blockingTool struct {
	name    string
	started chan struct{}
	release chan struct{}
}

func (b blockingTool) Definition() tools.Definition {
	return tools.Definition{
		Tool: ai.Tool{
			Name:        b.name,
			Description: "test async manifest tool",
			Parameters: map[string]any{
				"type":                 "object",
				"properties":           map[string]any{},
				"additionalProperties": false,
			},
		},
		Visibility: tools.VisibilityPreinstalled,
		Enabled:    true,
	}
}

func (b blockingTool) Execute(ctx context.Context, _ string) (string, error) {
	close(b.started)
	<-b.release
	return "ws=" + resource.WorkspaceFrom(ctx), nil
}

func TestManifestResolver(t *testing.T) {
	tools.StoreManifest(tools.Manifest{
		ID:        "res_call_1",
		CallID:    "res_call_1",
		Tool:      "bash",
		Status:    tools.ManifestCompleted,
		Truncated: true,
		Output:    "0123456789abcdef",
	})

	link := resource.Format(builtin.TypeManifest, "res_call_1")
	res, err := resource.Resolve(context.Background(), link)
	if err != nil {
		t.Fatalf("Resolve(%q) error = %v", link, err)
	}
	if res.Content != "0123456789abcdef" || res.Meta["tool"] != "bash" || res.Meta["truncated"] != true {
		t.Fatalf("Resolve(%q) = %+v", link, res)
	}

	paged, err := resource.Resolve(context.Background(), link+"?offset=4&limit=6")
	if err != nil {
		t.Fatalf("paged Resolve error = %v", err)
	}
	if paged.Content != "456789" || paged.Meta["remaining"] != 6 {
		t.Errorf("paged = %+v, want content 456789 with remaining 6", paged)
	}

	emptySlice, err := resource.Resolve(context.Background(), link+"?offset=4&limit=0")
	if err != nil || emptySlice.Content != "" {
		t.Errorf("zero-limit Resolve = (%+v, %v), want empty content", emptySlice, err)
	}

	if _, err := resource.Resolve(context.Background(), "manifest://does_not_exist"); !errors.Is(err, resource.ErrNotFound) {
		t.Errorf("missing manifest err = %v, want ErrNotFound", err)
	}
	if _, err := resource.Write(context.Background(), link, "x"); !errors.Is(err, resource.ErrReadOnly) {
		t.Errorf("Write manifest err = %v, want ErrReadOnly", err)
	}

	b := bus.New()
	defer b.Close()
	bt := blockingTool{
		name:    "test_async_manifest_tool",
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	tools.Register(bt)
	ex := tools.NewExecutor(b, "", "ag-manifest")

	doneCh := make(chan tools.Completed, 1)
	bus.Subscribe(b, string(tools.EventCompleted), func(_ context.Context, e bus.Event[tools.Completed]) error {
		doneCh <- e.Payload
		return nil
	})

	runCtx, cancel := context.WithCancel(resource.WithWorkspace(context.Background(), "/tmp/ws-async"))
	placeholder := ex.Run(runCtx, ai.ToolCall{
		CallID:    "c_async_m",
		Name:      bt.name,
		Arguments: `{"async": true}`,
	})
	cancel()
	invID, ok := tools.AsyncPlaceholderInvocation(placeholder.Output)
	if !ok {
		t.Fatalf("expected async placeholder, got %q", placeholder.Output)
	}
	<-bt.started

	running, err := resource.Resolve(context.Background(), resource.Format(builtin.TypeManifest, invID))
	if err != nil || running.Meta["status"] != tools.ManifestRunning {
		t.Fatalf("running manifest = (%+v, %v), want status=%q", running, err, tools.ManifestRunning)
	}

	close(bt.release)
	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("async tool did not complete in 2s")
	}

	finished, err := resource.Resolve(context.Background(), resource.Format(builtin.TypeManifest, invID))
	if err != nil || finished.Meta["status"] != tools.ManifestCompleted || finished.Content != "ws=/tmp/ws-async" {
		t.Fatalf("finished manifest = (%+v, %v), want completed ws=/tmp/ws-async", finished, err)
	}
}

func TestFileResolver(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(dir, "leak.txt")); err != nil {
		t.Fatal(err)
	}

	ctx := resource.WithWorkspace(context.Background(), dir)

	if _, err := resource.Write(ctx, "file://sub/note.txt", "line1\nline2\nline3\nline4"); err != nil {
		t.Fatalf("Write file:// error = %v", err)
	}
	res, err := resource.Resolve(ctx, "file://sub/note.txt?offset=2&limit=2")
	if err != nil {
		t.Fatalf("Resolve file:// error = %v", err)
	}
	if res.Content != "line2\nline3" || res.Meta["kind"] != "file" {
		t.Errorf("Resolve file:// = %+v", res)
	}

	absLink := "file://" + filepath.Join(dir, "sub", "note.txt")
	absRes, err := resource.Resolve(ctx, absLink)
	if err != nil || !strings.Contains(absRes.Content, "line1") {
		t.Fatalf("Resolve abs inside workspace = (%+v, %v)", absRes, err)
	}

	dirRes, err := resource.Resolve(ctx, "file://sub")
	if err != nil || dirRes.Content != "note.txt" || dirRes.Meta["kind"] != "dir" {
		t.Errorf("Resolve dir = (%+v, %v)", dirRes, err)
	}

	recRes, err := resource.Resolve(ctx, "file://.?recursive=true&depth=2")
	if err != nil || !strings.Contains(recRes.Content, filepath.Join("sub", "note.txt")) {
		t.Errorf("Resolve recursive = (%+v, %v)", recRes, err)
	}

	for _, bad := range []string{
		"file://../escape.txt",
		"file://" + outsideFile,
		"file://leak.txt",
	} {
		if _, err := resource.Resolve(ctx, bad); !errors.Is(err, resource.ErrInvalidLink) {
			t.Errorf("workspace escape %q err = %v, want ErrInvalidLink", bad, err)
		}
	}
	if _, err := resource.Resolve(ctx, "file://missing.txt"); !errors.Is(err, resource.ErrNotFound) {
		t.Errorf("missing file err = %v, want ErrNotFound", err)
	}
}

func TestAgentResolverAndTrackIntegration(t *testing.T) {
	if _, err := resource.Write(context.Background(), "agent://agt-2", "hi"); !errors.Is(err, resource.ErrUnavailable) {
		t.Fatalf("Write without bus err = %v, want ErrUnavailable", err)
	}

	b := bus.New()
	defer b.Close()

	tr := ctxmgr.NewTrack(b, "agt-2")

	received := make(chan bus.Event[builtin.AgentMessage], 2)
	bus.Subscribe(b, string(builtin.EventAgentMessage), func(_ context.Context, e bus.Event[builtin.AgentMessage]) error {
		received <- e
		return nil
	})

	ctx := resource.WithAgentID(bus.WithBus(context.Background(), b), "agt-1")
	if _, err := resource.Write(ctx, "agent://agt-2/review", "check diff"); err != nil {
		t.Fatalf("Write agent:// error = %v", err)
	}
	if _, err := resource.Write(ctx, "agent://agt-2/ping", "alive?"); err != nil {
		t.Fatalf("Write second agent:// error = %v", err)
	}

	select {
	case ev := <-received:
		if ev.Seq == 0 || ev.AgentID != "agt-2" || ev.Payload.From != "agt-1" || ev.Payload.Topic != "review" || ev.Payload.Content != "check diff" {
			t.Errorf("bus event = %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("agent message event not received on bus")
	}

	deadline := time.Now().Add(2 * time.Second)
	for len(tr.Path()) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("ctxmgr Track received %d messages, want 2", len(tr.Path()))
		}
		time.Sleep(2 * time.Millisecond)
	}
	if tr.PendingNotifications() != 2 {
		t.Errorf("PendingNotifications = %d, want 2", tr.PendingNotifications())
	}

	res, err := resource.Resolve(ctx, "agent://agt-2/review")
	if err != nil {
		t.Fatalf("Resolve agent:// error = %v", err)
	}
	if res.Meta["count"] != 1 || !strings.Contains(res.Content, "check diff") || strings.Contains(res.Content, "alive?") {
		t.Errorf("filtered Resolve = %+v", res)
	}

	allRes, err := resource.Resolve(ctx, "agent://agt-2?limit=1")
	if err != nil || allRes.Meta["count"] != 1 || !strings.Contains(allRes.Content, "alive?") {
		t.Errorf("limited Resolve = (%+v, %v)", allRes, err)
	}
}

func TestTimeResolver(t *testing.T) {
	specRes, err := resource.Resolve(context.Background(), "time://2026-11-27T12:00:00Z/agent://agt-2?topic=check")
	if err != nil {
		t.Fatalf("Resolve time spec error = %v", err)
	}
	if specRes.Meta["target"] != "agent://agt-2?topic=check" {
		t.Errorf("spec meta = %+v", specRes.Meta)
	}

	b := bus.New()
	tr := ctxmgr.NewTrack(b, "agt-src")

	ctx := resource.WithAgentID(bus.WithBus(context.Background(), b), "agt-src")

	agentCh := make(chan builtin.AgentMessage, 1)
	bus.Subscribe(b, string(builtin.EventAgentMessage), func(_ context.Context, e bus.Event[builtin.AgentMessage]) error {
		agentCh <- e.Payload
		return nil
	})

	scheduled, err := resource.Write(ctx, "time://+20ms/agent://agt-dst?topic=remind", "run tests")
	if err != nil {
		t.Fatalf("Write time:// error = %v", err)
	}
	handle := scheduled.Link.Raw
	if !strings.HasPrefix(handle, "time://delivery/dlv_") {
		t.Fatalf("unexpected handle %q", handle)
	}

	select {
	case msg := <-agentCh:
		if msg.To != "agt-dst" || msg.Topic != "remind" || msg.Content != "run tests" {
			t.Errorf("delivered message = %+v", msg)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed agent delivery did not arrive within 2s")
	}

	slashHandle := "time:///" + strings.TrimPrefix(handle, "time://")
	deadline := time.Now().Add(2 * time.Second)
	for {
		status, err := resource.Resolve(ctx, slashHandle)
		if err != nil {
			t.Fatalf("Resolve handle error = %v", err)
		}
		if status.Meta["status"] == builtin.DeliveryDelivered {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("delivery status stayed %v, want delivered", status.Meta["status"])
		}
		time.Sleep(5 * time.Millisecond)
	}

	timeCh := make(chan builtin.TimeDelivered, 1)
	bus.Subscribe(b, string(builtin.EventTimeDelivered), func(_ context.Context, e bus.Event[builtin.TimeDelivered]) error {
		timeCh <- e.Payload
		return nil
	})
	if _, err := resource.Write(ctx, "time://after/15ms", "self-tick"); err != nil {
		t.Fatalf("Write bus-only time:// error = %v", err)
	}
	select {
	case td := <-timeCh:
		if td.Content != "self-tick" {
			t.Errorf("TimeDelivered = %+v", td)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("time.delivered event did not arrive")
	}

	deadline = time.Now().Add(2 * time.Second)
	for len(tr.Path()) < 1 {
		if time.Now().After(deadline) {
			t.Fatal("time.delivered was not folded into ctxmgr Track")
		}
		time.Sleep(2 * time.Millisecond)
	}

	sched := builtin.NewScheduler()
	defer sched.Close()
	schedCtx := builtin.WithScheduler(ctx, sched)
	longRes, err := resource.Write(schedCtx, "time://+1h?to=agent://agt-dst", "later")
	if err != nil {
		t.Fatalf("Write long time:// error = %v", err)
	}
	id, _ := longRes.Meta["id"].(string)
	if !sched.Cancel(id) {
		t.Fatal("Cancel returned false for pending delivery")
	}
	cancelled, err := resource.Resolve(schedCtx, longRes.Link.Raw)
	if err != nil || cancelled.Meta["status"] != builtin.DeliveryCancelled {
		t.Errorf("cancelled status = (%+v, %v)", cancelled, err)
	}

	if err := b.Close(); err != nil {
		t.Fatalf("bus Close error = %v", err)
	}
	if _, err := resource.Write(ctx, "time://+10ms/agent://agt-dst", "after close"); !errors.Is(err, resource.ErrUnavailable) {
		t.Errorf("Write after bus Close err = %v, want ErrUnavailable", err)
	}

	if _, err := resource.Write(ctx, "time://+5ms/manifest://c1", "x"); !errors.Is(err, resource.ErrReadOnly) {
		t.Errorf("read-only target err = %v, want ErrReadOnly", err)
	}
	if _, err := resource.Write(ctx, "time://+5ms/unknown://x", "x"); !errors.Is(err, resource.ErrUnknownType) {
		t.Errorf("unknown target err = %v, want ErrUnknownType", err)
	}
	if _, err := resource.Write(ctx, "time://not-a-time/agent://agt-dst", "x"); !errors.Is(err, resource.ErrInvalidLink) {
		t.Errorf("bad time spec err = %v, want ErrInvalidLink", err)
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
	if strings.HasPrefix(wFile.Output, "error:") {
		t.Fatalf("write file:// failed: %s", wFile.Output)
	}

	rFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "cr1",
		Name:      "read",
		Arguments: `{"path": "file://hello.txt", "offset": 2, "limit": 1}`,
	})
	if rFile.Output != "beta" {
		t.Fatalf("read file:// = %q, want %q", rFile.Output, "beta")
	}

	wAgent := ex.Run(ctx, ai.ToolCall{
		CallID:    "cw2",
		Name:      "write",
		Arguments: `{"path": "agent://agt-peer/sync", "content": "hello peer"}`,
	})
	if strings.HasPrefix(wAgent.Output, "error:") {
		t.Fatalf("write agent:// failed: %s", wAgent.Output)
	}

	rAgent := ex.Run(ctx, ai.ToolCall{
		CallID:    "cr2",
		Name:      "read",
		Arguments: `{"path": "agent://agt-peer/sync"}`,
	})
	if !strings.Contains(rAgent.Output, "hello peer") {
		t.Fatalf("read agent:// = %q, want message body", rAgent.Output)
	}

	tools.StoreToolOutput("call_meta_m", "abcdefghij")
	rManifest := ex.Run(ctx, ai.ToolCall{
		CallID:    "cr3",
		Name:      "read",
		Arguments: `{"path": "manifest://call_meta_m", "offset": 2, "limit": 4}`,
	})
	if rManifest.Output != "cdef" {
		t.Fatalf("read manifest:// = %q, want cdef", rManifest.Output)
	}

	exp := ex.Run(ctx, ai.ToolCall{
		CallID:    "ce1",
		Name:      "expand_tool_result",
		Arguments: `{"call_id": "manifest://call_meta_m", "offset": 0, "limit": 5}`,
	})
	if !strings.Contains(exp.Output, "abcde") {
		t.Fatalf("expand_tool_result manifest:// = %q, want abcde", exp.Output)
	}

	// edit, glob, grep, bash, expand_tool_result over file://, manifest://, agent://, time://
	eFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "ced1",
		Name:      "edit",
		Arguments: `{"path": "file://hello.txt", "old": "beta", "new": "BETA"}`,
	})
	if strings.HasPrefix(eFile.Output, "error:") {
		t.Fatalf("edit file:// failed: %s", eFile.Output)
	}
	if got := ex.Run(ctx, ai.ToolCall{CallID: "cr4", Name: "read", Arguments: `{"path": "hello.txt"}`}).Output; got != "alpha\nBETA\ngamma" {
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
	if gFile.Output != "sub/item.go" {
		t.Fatalf("glob file://. = %q, want sub/item.go", gFile.Output)
	}

	grepFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "cgr1",
		Name:      "grep",
		Arguments: `{"pattern": "beta", "path": "file://hello.txt", "ignore_case": true}`,
	})
	if !strings.Contains(grepFile.Output, ":2:BETA") {
		t.Fatalf("grep file:// = %q, want line 2 BETA", grepFile.Output)
	}

	tools.StoreToolOutput("call_grep_m", "line one\nneedle here\nline three")
	grepManifest := ex.Run(ctx, ai.ToolCall{
		CallID:    "cgr2",
		Name:      "grep",
		Arguments: `{"pattern": "needle", "path": "manifest://call_grep_m"}`,
	})
	if grepManifest.Output != "manifest://call_grep_m:2:needle here" {
		t.Fatalf("grep manifest:// = %q", grepManifest.Output)
	}

	grepAgent := ex.Run(ctx, ai.ToolCall{
		CallID:    "cgr3",
		Name:      "grep",
		Arguments: `{"pattern": "peer", "path": "agent://agt-peer/sync"}`,
	})
	if !strings.Contains(grepAgent.Output, "agent://agt-peer/sync:1:") || !strings.Contains(grepAgent.Output, "hello peer") {
		t.Fatalf("grep agent:// = %q", grepAgent.Output)
	}

	bFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "cb1",
		Name:      "bash",
		Arguments: `{"command": "pwd", "cwd": "file://sub"}`,
	})
	wantSub, _ := filepath.EvalSymlinks(filepath.Join(dir, "sub"))
	gotSub, _ := filepath.EvalSymlinks(strings.TrimSpace(bFile.Output))
	if gotSub != wantSub {
		t.Fatalf("bash cwd=file://sub pwd = %q, want %q", gotSub, wantSub)
	}

	expFile := ex.Run(ctx, ai.ToolCall{
		CallID:    "ce2",
		Name:      "expand_tool_result",
		Arguments: `{"call_id": "file://hello.txt", "offset": 6, "limit": 4}`,
	})
	if !strings.Contains(expFile.Output, "BETA") {
		t.Fatalf("expand_tool_result file:// = %q, want BETA", expFile.Output)
	}

	// Unsupported capability returns a clear error instead of falling back to os.*
	if badEdit := ex.Run(ctx, ai.ToolCall{
		CallID:    "ced_bad",
		Name:      "edit",
		Arguments: `{"path": "agent://agt-peer/sync", "old": "hello", "new": "hi"}`,
	}); !strings.Contains(badEdit.Output, "not supported") {
		t.Errorf("edit agent:// = %q, want unsupported error", badEdit.Output)
	}
	if badExec := ex.Run(ctx, ai.ToolCall{
		CallID:    "cb_bad",
		Name:      "bash",
		Arguments: `{"command": "echo hi", "cwd": "time://+1m"}`,
	}); !strings.Contains(badExec.Output, "not supported") {
		t.Errorf("bash time:// = %q, want unsupported error", badExec.Output)
	}

	// Workspace escape rejected for plain path through edit as well.
	if esc := ex.Run(ctx, ai.ToolCall{
		CallID:    "ced_esc",
		Name:      "edit",
		Arguments: `{"path": "../outside.txt", "old": "a", "new": "b"}`,
	}); !strings.Contains(esc.Output, "escapes workspace") {
		t.Errorf("edit escaping workspace = %q, want escape error", esc.Output)
	}
}
