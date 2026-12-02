package ctxmgr

import (
	"context"
	"testing"
	"time"

	"anyagent/pkg/agent"
	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
)

func TestTrackEmitsContextCheckpointedOnEveryOp(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New(b, "t1", "ag1")
	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	gotCh := make(chan bus.Event[ContextCheckpointed], 8)
	if _, err := bus.Subscribe(context.Background(), b, string(EventContextCheckpointed), func(_ context.Context, e bus.Event[ContextCheckpointed]) error {
		gotCh <- e
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	ctx := bus.WithCorrelationID(context.Background(), "corr-ckpt-1")
	tr.ExecContext(ctx, SystemOp("system prompt"))
	tr.ExecContext(ctx, UserOp("hello"))
	tr.ExecContext(ctx, ModelOp(ai.Message{Role: ai.RoleAssistant, Content: "world"}))
	if err := c.EmitOutOfBudget(ctx); err != nil {
		t.Fatalf("EmitOutOfBudget: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 4 })

	wantOps := []struct {
		id   uint64
		op   OpType
		head bool
	}{
		{1, OpSystem, false},
		{2, OpUser, false},
		{3, OpModel, false},
		{4, OpCompress, true},
	}

	for i, want := range wantOps {
		select {
		case ev := <-gotCh:
			if ev.AgentID != "ag1" {
				t.Errorf("event[%d].AgentID = %q, want ag1", i, ev.AgentID)
			}
			if ev.Payload.CheckpointID != want.id || ev.Payload.OpType != want.op || ev.Payload.Head != want.head {
				t.Errorf("event[%d].Payload = %+v, want {ID:%d Op:%q Head:%v}", i, ev.Payload, want.id, want.op, want.head)
			}
			if ev.Payload.CorrelationID != "corr-ckpt-1" {
				t.Errorf("event[%d].Payload.CorrelationID = %q, want corr-ckpt-1", i, ev.Payload.CorrelationID)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for checkpoint event %d", i)
		}
	}
}
