package tools

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
)

func scopeCtx(b *bus.Bus, tenantID, agentID string) context.Context {
	return resource.WithScope(context.Background(), resource.Scope{
		Bus:      b,
		TenantID: tenantID,
		AgentID:  agentID,
	})
}

func TestManifestBusAndAgentIsolation(t *testing.T) {
	bA := bus.New()
	defer bA.Close()
	bB := bus.New()
	defer bB.Close()

	ctxA1 := scopeCtx(bA, "tenant-iso-a", "ag1")
	ctxA2 := scopeCtx(bA, "tenant-iso-a", "ag2")
	ctxB1 := scopeCtx(bB, "tenant-iso-b", "ag1")
	ctxB1SameEmptyTenant := scopeCtx(bB, "", "ag1")
	ctxA1EmptyTenant := scopeCtx(bA, "", "ag1")

	StoreManifestContext(ctxA1, Manifest{
		ID:     "shared_id",
		Tool:   "bash",
		Status: ManifestCompleted,
		Output: "secret-from-a1",
	})
	StoreManifestContext(ctxB1, Manifest{
		ID:     "shared_id",
		Tool:   "bash",
		Status: ManifestCompleted,
		Output: "secret-from-b1",
	})

	// Same bus + same agent reads its own manifest (even with colliding ID).
	if m, ok := LoadManifestContext(ctxA1, "shared_id"); !ok || m.Output != "secret-from-a1" || m.Status != ManifestCompleted {
		t.Fatalf("bus-a ag1 read = (%+v, %v), want secret-from-a1", m, ok)
	}
	if m, ok := LoadManifestContext(ctxB1, "shared_id"); !ok || m.Output != "secret-from-b1" {
		t.Fatalf("bus-b ag1 read = (%+v, %v), want secret-from-b1", m, ok)
	}
	// Separate buses with empty tenantID still stay isolated.
	if m, ok := LoadManifestContext(ctxA1EmptyTenant, "shared_id"); !ok || m.Output != "secret-from-a1" {
		t.Fatalf("bus-a empty-tenant ag1 read = (%+v, %v), want secret-from-a1", m, ok)
	}
	if m, ok := LoadManifestContext(ctxB1SameEmptyTenant, "shared_id"); !ok || m.Output != "secret-from-b1" {
		t.Fatalf("bus-b empty-tenant ag1 read = (%+v, %v), want secret-from-b1", m, ok)
	}

	// Cross-agent on same bus is denied.
	if _, ok := LoadManifestContext(ctxA2, "shared_id"); ok {
		t.Error("bus-a ag2 read bus-a ag1's manifest")
	}

	// Unscoped callers (missing bus or agentID) cannot store or load manifests.
	StoreManifestContext(context.Background(), Manifest{ID: "unscoped_id", Status: ManifestCompleted, Output: "nope"})
	if _, ok := LoadManifestContext(context.Background(), "shared_id"); ok {
		t.Error("unscoped context read scoped manifest")
	}
	if _, ok := LoadManifestContext(context.Background(), "unscoped_id"); ok {
		t.Error("unscoped StoreManifestContext should be ignored")
	}
	if _, ok := LoadManifestContext(resource.WithBus(context.Background(), bA), "shared_id"); ok {
		t.Error("missing agentID read scoped manifest")
	}
	if _, ok := LoadManifestContext(resource.WithAgentID(context.Background(), "ag1"), "shared_id"); ok {
		t.Error("missing bus read scoped manifest")
	}
}

func TestManifestEvictionScopedPerAgent(t *testing.T) {
	b := bus.New()
	defer b.Close()

	ctxVictim := scopeCtx(b, "tenant-evict", "ag-victim")
	ctxFlood := scopeCtx(b, "tenant-evict", "ag-flood")

	StoreManifestContext(ctxVictim, Manifest{ID: "victim_keep", Status: ManifestCompleted, Output: "intact"})
	for i := 0; i < maxStoredOutputs+50; i++ {
		StoreManifestContext(ctxFlood, Manifest{
			ID:     fmt.Sprintf("flood_%d", i),
			Status: ManifestCompleted,
			Output: "x",
		})
	}

	if m, ok := LoadManifestContext(ctxVictim, "victim_keep"); !ok || m.Output != "intact" {
		t.Fatalf("victim manifest evicted by another agent: (%+v, %v)", m, ok)
	}
	if _, ok := LoadManifestContext(ctxFlood, "flood_0"); ok {
		t.Error("oldest flood entry should have been evicted within its own scope")
	}
	if _, ok := LoadManifestContext(ctxFlood, fmt.Sprintf("flood_%d", maxStoredOutputs+49)); !ok {
		t.Error("newest flood entry missing")
	}
}

func TestTruncateOutputFormatAndUTF8Head(t *testing.T) {
	b := bus.New()
	defer b.Close()
	ctx := scopeCtx(b, "tenant-trunc", "ag-trunc")

	// 399 ASCII bytes + a 3-byte UTF-8 rune ("中") straddling the 400-byte cut,
	// followed by padding past OutputViewLimit.
	body := strings.Repeat("a", OutputHeadBytes-1) + "中" + strings.Repeat("z", OutputViewLimit)
	stub := truncateOutput(ctx, "call_utf8", "bash", body)

	wantHead := strings.Repeat("a", OutputHeadBytes-1) + "中"
	if !utf8.ValidString(stub) {
		t.Errorf("truncated stub contains invalid UTF-8: %q", stub)
	}
	wantStub := fmt.Sprintf(
		"[tool_result truncated (bash): %d bytes exceed the %d-byte view limit. First %d bytes:\n%s\n… call expand_tool_result with call_id \"call_utf8\" (and optional offset/limit) to read the full output in pages.]",
		len(body), OutputViewLimit, OutputHeadBytes, wantHead,
	)
	if stub != wantStub {
		t.Errorf("stub format drifted:\n got %q\nwant %q", stub, wantStub)
	}
	if m, ok := LoadManifestContext(ctx, "call_utf8"); !ok || m.Output != body {
		t.Errorf("stored output length = %d (found %v), want %d", len(m.Output), ok, len(body))
	}
}

func TestExecutorCloseAndBusCloseCleanManifests(t *testing.T) {
	Register(stubTool{def: stubDef("stub_close_huge"), out: strings.Repeat("q", OutputViewLimit+5)})
	b := bus.New()
	ex1 := NewExecutor(b, "tenant-close", "ag-close-1")
	ex2 := NewExecutor(b, "tenant-close", "ag-close-2")

	ex1.Run(context.Background(), ai.ToolCall{
		CallID: "c_close_1", Name: "stub_close_huge", Arguments: `{"command":"x"}`,
	})
	ex2.Run(context.Background(), ai.ToolCall{
		CallID: "c_close_2", Name: "stub_close_huge", Arguments: `{"command":"x"}`,
	})
	ctx1 := scopeCtx(b, "tenant-close", "ag-close-1")
	ctx2 := scopeCtx(b, "tenant-close", "ag-close-2")
	if _, ok := LoadManifestContext(ctx1, "c_close_1"); !ok {
		t.Fatal("expected ag-close-1 manifest before Close")
	}
	if _, ok := LoadManifestContext(ctx2, "c_close_2"); !ok {
		t.Fatal("expected ag-close-2 manifest before Close")
	}

	// Closing ex1 cleans only ag-close-1's manifests; ag-close-2 remains intact.
	ex1.Close()
	ex1.Close() // idempotent
	if _, ok := LoadManifestContext(ctx1, "c_close_1"); ok {
		t.Error("ag-close-1 manifest leaked after Executor.Close")
	}
	if _, ok := LoadManifestContext(ctx2, "c_close_2"); !ok {
		t.Error("ag-close-2 manifest unexpectedly deleted by ex1.Close")
	}

	// Closing bus cleans all remaining manifests on b.
	if err := b.Close(); err != nil {
		t.Fatalf("bus Close error = %v", err)
	}
	if _, ok := LoadManifestContext(ctx2, "c_close_2"); ok {
		t.Error("manifest leaked after bus Close")
	}
}
