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

	c := agent.New("t1", "ag1", b)
	tr := NewTrack(b, "ag1")

	gotCh := make(chan bus.Event[ContextCheckpointed], 8)
	bus.Subscribe(b, string(EventContextCheckpointed), func(_ context.Context, e bus.Event[ContextCheckpointed]) error {
		gotCh <- e
		return nil
	})

	ctx := context.Background()
	if err := c.EmitInstructions(ctx, "system prompt"); err != nil {
		t.Fatalf("EmitInstructions: %v", err)
	}
	if err := c.EmitUserInput(ctx, "hello"); err != nil {
		t.Fatalf("EmitUserInput: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 2 })

	tr.Exec(ModelOp(ai.Message{Role: ai.RoleAssistant, Content: "world"}))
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
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for checkpoint event %d", i)
		}
	}
}
