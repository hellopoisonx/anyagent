package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
)

type quotaPayload struct{ Max int }

func recvEvent[T any](t *testing.T, ch <-chan T, within time.Duration) T {
	t.Helper()
	select {
	case e := <-ch:
		return e
	case <-time.After(within):
		t.Fatalf("timed out waiting for event after %s", within)
		var zero T
		return zero
	}
}

func TestTokenBudgetBoundary(t *testing.T) {
	c := New("t1", "ag1", bus.New())
	c.Budget.Limit = 100
	if c.RecordUsage(60, 0) {
		t.Fatal("exceeded reported before reaching limit")
	}
	if !c.RecordUsage(0, 40) {
		t.Fatal("exceeded not reported at exact limit")
	}
	if c.Budget.Used() != 100 {
		t.Errorf("Used = %d, want 100", c.Budget.Used())
	}
	if c.Budget.Remaining() != 0 {
		t.Errorf("Remaining = %d, want 0", c.Budget.Remaining())
	}
}

func TestExtRoundTrip(t *testing.T) {
	c := New("t1", "ag1", bus.New())
	want := quotaPayload{Max: 3}
	if err := SetExt(c, "tool.quota", want); err != nil {
		t.Fatalf("SetExt: %v", err)
	}
	got, err := GetExt[quotaPayload](c, "tool.quota")
	if err != nil {
		t.Fatalf("GetExt: %v", err)
	}
	if got != want {
		t.Errorf("got %+v, want %+v", got, want)
	}

	v, err := GetExt[quotaPayload](c, "missing")
	if !errors.Is(err, ErrNotExist) {
		t.Fatalf("missing key: err = %v, want ErrNotExist", err)
	}
	if v != (quotaPayload{}) {
		t.Errorf("missing key: got %+v, want zero value", v)
	}
}

func TestEmitEndToEnd(t *testing.T) {
	b := bus.New()
	defer b.Close()
	c := New("t1", "ag1", b)
	ch := make(chan bus.Event[quotaPayload], 1)
	bus.Subscribe[quotaPayload](b, "agent.user_input", func(ctx context.Context, e bus.Event[quotaPayload]) error {
		ch <- e
		return nil
	})

	want := quotaPayload{Max: 7}
	if err := Emit(c, context.Background(), EventUserInput, want); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	e := recvEvent(t, ch, time.Second)
	if e.AgentID != c.ID {
		t.Errorf("AgentID = %q, want %q", e.AgentID, c.ID)
	}
	if e.TraceID != c.TraceID {
		t.Errorf("TraceID = %q, want %q", e.TraceID, c.TraceID)
	}
	if e.Payload != want {
		t.Errorf("Payload = %+v, want %+v", e.Payload, want)
	}

	audit := c.Audit()
	if len(audit) != 1 {
		t.Fatalf("audit len = %d, want 1", len(audit))
	}
	if audit[0].Seq != e.Seq {
		t.Errorf("audit Seq = %d, want %d", audit[0].Seq, e.Seq)
	}
	if audit[0].Type != EventUserInput {
		t.Errorf("audit Type = %q, want %q", audit[0].Type, EventUserInput)
	}
	raw, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !bytes.Equal(audit[0].Payload, raw) {
		t.Errorf("audit Payload = %s, want %s", audit[0].Payload, raw)
	}
}

func TestSnapshotRestoreRoundTrip(t *testing.T) {
	b := bus.New()
	defer b.Close()
	c := New("t1", "ag1", b)
	c.AppendHistory(
		ai.Message{Role: ai.RoleUser, Content: "hi"},
		ai.ToolCall{CallID: "c1", Name: "lookup", Arguments: `{"q":"x"}`},
		ai.ToolResult{CallID: "c1", Output: "ok"},
		ai.Reasoning{ID: "r1", Summary: "sum", Content: "thought", EncryptedContent: "enc"},
	)
	c.Model.Adapter = "openai"
	c.Model.Model = "gpt-5"
	c.Model.Instructions = "be brief"
	c.Budget = TokenBudget{Limit: 100, UsedPrompt: 30, UsedCompletion: 40}
	if err := SetExt(c, "tool.quota", quotaPayload{Max: 5}); err != nil {
		t.Fatalf("SetExt: %v", err)
	}
	if err := Emit(c, context.Background(), EventUserInput, quotaPayload{Max: 5}); err != nil {
		t.Fatalf("Emit: %v", err)
	}

	data, err := c.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	nb := bus.New()
	defer nb.Close()
	r, err := Restore(data, nb)
	if err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if r.ID != c.ID || r.TenantID != c.TenantID || r.TraceID != c.TraceID {
		t.Errorf("identity = %q/%q/%q, want %q/%q/%q",
			r.ID, r.TenantID, r.TraceID, c.ID, c.TenantID, c.TraceID)
	}
	if !r.CreatedAt.Equal(c.CreatedAt) || !r.UpdatedAt.Equal(c.UpdatedAt) {
		t.Error("timestamps not preserved")
	}
	if r.Model.Adapter != c.Model.Adapter || r.Model.Model != c.Model.Model ||
		r.Model.Instructions != c.Model.Instructions {
		t.Error("ModelState scalar fields not preserved")
	}
	if !reflect.DeepEqual(r.History(), c.History()) {
		t.Errorf("history round-trip mismatch:\n got %#v\nwant %#v", r.History(), c.History())
	}
	if r.Budget != c.Budget {
		t.Errorf("Budget = %+v, want %+v", r.Budget, c.Budget)
	}
	if got, err := GetExt[quotaPayload](r, "tool.quota"); err != nil || got != (quotaPayload{Max: 5}) {
		t.Errorf("ext round-trip: got %+v err %v", got, err)
	}
	cAudit, rAudit := c.Audit(), r.Audit()
	if len(rAudit) != len(cAudit) {
		t.Fatalf("audit len = %d, want %d", len(rAudit), len(cAudit))
	}
	for i := range cAudit {
		if rAudit[i].Seq != cAudit[i].Seq || rAudit[i].Type != cAudit[i].Type ||
			!rAudit[i].Time.Equal(cAudit[i].Time) ||
			!bytes.Equal(rAudit[i].Payload, cAudit[i].Payload) {
			t.Errorf("audit[%d] mismatch: got %+v, want %+v", i, rAudit[i], cAudit[i])
		}
	}

	// Restored context is live on the new bus.
	ch := make(chan bus.Event[quotaPayload], 1)
	bus.Subscribe[quotaPayload](nb, "agent.user_input", func(ctx context.Context, e bus.Event[quotaPayload]) error {
		ch <- e
		return nil
	})
	if err := Emit(r, context.Background(), EventUserInput, quotaPayload{Max: 9}); err != nil {
		t.Fatalf("Emit on restored: %v", err)
	}
	e := recvEvent(t, ch, time.Second)
	if e.AgentID != r.ID || e.TraceID != r.TraceID || e.Payload != (quotaPayload{Max: 9}) {
		t.Errorf("restored event = %+v (agent %q trace %q)", e.Payload, e.AgentID, e.TraceID)
	}
}

func TestRestoreValidation(t *testing.T) {
	nb := bus.New()
	defer nb.Close()
	if _, err := Restore([]byte("{}"), nb); err == nil {
		t.Error("snapshot without id/tenantID: expected error")
	}
	if _, err := Restore(nil, nil); err == nil {
		t.Error("nil bus: expected error")
	}
}
