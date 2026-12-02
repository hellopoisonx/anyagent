package tools_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
	"anyagent/pkg/tools"
)

type blockingManifestTool struct {
	name    string
	started chan struct{}
	release chan struct{}
}

func (b blockingManifestTool) Definition() tools.Definition {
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

func (b blockingManifestTool) Execute(ctx context.Context, _ string) (string, error) {
	close(b.started)
	<-b.release
	return "ws=" + resource.WorkspaceFrom(ctx), nil
}

func resolveURI(ctx context.Context, raw string) (resource.Result, error) {
	link, err := resource.Parse(raw)
	if err != nil {
		return resource.Result{}, err
	}
	return resource.ResolveLink(ctx, link)
}

func TestManifestResourceResolver(t *testing.T) {
	if !slices.Contains(resource.Types(), resource.TypeManifest) {
		t.Fatalf("resource.Types() = %v, missing %q", resource.Types(), resource.TypeManifest)
	}

	b := bus.New()
	defer b.Close()
	ownerCtx := resource.WithScope(context.Background(), resource.Scope{
		Bus:     b,
		AgentID: "ag-manifest",
	})

	tools.StoreManifestContext(ownerCtx, tools.Manifest{
		ID:        "res_call_1",
		CallID:    "res_call_1",
		Tool:      "bash",
		Status:    tools.ManifestCompleted,
		Truncated: true,
		Output:    "0123456789abcdef",
	})

	uri := resource.Format(resource.TypeManifest, "res_call_1")
	res, err := resolveURI(ownerCtx, uri)
	if err != nil {
		t.Fatalf("Resolve(%q) error = %v", uri, err)
	}
	if res.Content != "0123456789abcdef" || res.Meta["tool"] != "bash" || res.Meta["truncated"] != true {
		t.Fatalf("Resolve(%q) = %+v", uri, res)
	}

	paged, err := resolveURI(ownerCtx, uri+"?offset=4&limit=6")
	if err != nil {
		t.Fatalf("paged Resolve error = %v", err)
	}
	if paged.Content != "456789" || paged.Meta["remaining"] != 6 {
		t.Errorf("paged = %+v, want content 456789 with remaining 6", paged)
	}

	emptySlice, err := resolveURI(ownerCtx, uri+"?offset=4&limit=0")
	if err != nil || emptySlice.Content != "" {
		t.Errorf("zero-limit Resolve = (%+v, %v), want empty content", emptySlice, err)
	}

	if _, err := resolveURI(ownerCtx, "manifest://does_not_exist"); !errors.Is(err, resource.ErrNotFound) {
		t.Errorf("missing manifest err = %v, want ErrNotFound", err)
	}
	parsedLink, err := resource.Parse(uri)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resource.WriteLink(ownerCtx, parsedLink, "x"); !errors.Is(err, resource.ErrReadOnly) {
		t.Errorf("WriteLink manifest err = %v, want ErrReadOnly", err)
	}

	bt := blockingManifestTool{
		name:    "test_async_manifest_tool",
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	tools.Register(bt)
	ex := tools.NewExecutor(b, "", "ag-manifest")

	doneCh := make(chan tools.Completed, 1)
	if _, err := bus.Subscribe(context.Background(), b, string(tools.EventCompleted), func(_ context.Context, e bus.Event[tools.Completed]) error {
		doneCh <- e.Payload
		return nil
	}); err != nil {
		t.Fatalf("bus.Subscribe error = %v", err)
	}

	runCtx, cancel := context.WithCancel(resource.WithWorkspace(context.Background(), "/tmp/ws-async"))
	runRes := ex.Run(runCtx, ai.ToolCall{
		CallID:    "c_async_m",
		Name:      bt.name,
		Arguments: `{"async": true}`,
	})
	cancel()
	if !runRes.IsAsync() {
		t.Fatalf("expected async RunResult, got %+v", runRes)
	}
	invID := runRes.AsyncInvocationID
	<-bt.started

	invURI := resource.Format(resource.TypeManifest, invID)
	running, err := resolveURI(ownerCtx, invURI)
	if err != nil || running.Meta["status"] != tools.ManifestRunning {
		t.Fatalf("running manifest = (%+v, %v), want status=%q", running, err, tools.ManifestRunning)
	}
	invLink, err := resource.Parse(invURI)
	if err != nil {
		t.Fatal(err)
	}
	runningGrep, err := resource.GrepLink(ownerCtx, invLink, resource.GrepRequest{Pattern: "ws="})
	if err != nil || runningGrep.Meta["status"] != tools.ManifestRunning || !strings.Contains(runningGrep.Content, "status=running") {
		t.Fatalf("grep running manifest = (%+v, %v), want running notice", runningGrep, err)
	}

	// Another agent on the same bus or another bus cannot resolve or grep ag-manifest's manifest.
	otherAgentCtx := resource.WithScope(context.Background(), resource.Scope{Bus: b, AgentID: "ag-other"})
	if _, err := resolveURI(otherAgentCtx, invURI); !errors.Is(err, resource.ErrNotFound) {
		t.Errorf("cross-agent manifest Resolve err = %v, want ErrNotFound", err)
	}
	bOther := bus.New()
	defer bOther.Close()
	otherBusCtx := resource.WithScope(context.Background(), resource.Scope{Bus: bOther, TenantID: "tenant-other", AgentID: "ag-manifest"})
	if _, err := resource.GrepLink(otherBusCtx, invLink, resource.GrepRequest{Pattern: "."}); !errors.Is(err, resource.ErrNotFound) {
		t.Errorf("cross-bus manifest Grep err = %v, want ErrNotFound", err)
	}

	close(bt.release)
	select {
	case <-doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("async tool did not complete in 2s")
	}

	finished, err := resolveURI(ownerCtx, invURI)
	if err != nil || finished.Meta["status"] != tools.ManifestCompleted || finished.Content != "ws=/tmp/ws-async" {
		t.Fatalf("finished manifest = (%+v, %v), want completed ws=/tmp/ws-async", finished, err)
	}
}
