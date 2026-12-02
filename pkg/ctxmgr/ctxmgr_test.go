package ctxmgr

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"anyagent/pkg/agent"
	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
)

// waitFor polls cond until it holds or the deadline expires; delivery is
// asynchronous, so the track only converges after the bus worker runs.
func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition not met within 2s")
}

func userMsg(content string) ai.Message { return ai.Message{Role: ai.RoleUser, Content: content} }

func assertSequentialIDs(t *testing.T, path []*Checkpoint) {
	t.Helper()
	for i, cp := range path {
		if cp.ID != uint64(i+1) {
			t.Errorf("path[%d].ID = %d, want %d", i, cp.ID, i+1)
		}
	}
}

func TestTrackSyncUserCheckpointsAndViews(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	tr.ExecContext(ctx, UserOp("hello"))
	tr.ExecContext(ctx, UserOp("world"))

	path := tr.Path()
	if len(path) != 2 {
		t.Fatalf("len(Path) = %d, want 2", len(path))
	}
	assertSequentialIDs(t, path)
	if path[0].OpType != OpUser || path[1].OpType != OpUser {
		t.Errorf("checkpoint OpTypes = %q, %q, want %q", path[0].OpType, path[1].OpType, OpUser)
	}
	if path[0].Prev != nil || path[1].Prev != path[0] {
		t.Error("checkpoints are not linked tip-ward in order")
	}

	// No Head yet: agent-side and LLM-visible views coincide.
	want := []ai.Input{userMsg("hello"), userMsg("world")}
	if got := tr.Visible(); !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
	if got := tr.Inputs(); !reflect.DeepEqual(got, want) {
		t.Errorf("Inputs = %#v, want %#v", got, want)
	}
}

// TestFoldEmptyTrack pins the empty-track contract: an untouched track folds
// both views to empty, non-nil slices.
func TestFoldEmptyTrack(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	for name, got := range map[string][]ai.Input{"Visible": tr.Visible(), "Inputs": tr.Inputs()} {
		if got == nil || len(got) != 0 {
			t.Errorf("%s = %#v, want empty non-nil slice", name, got)
		}
	}
}

// TestCompressionForksNewHead: EventOutOfBudget runs the compress op, folding
// the visible window into a Head checkpoint; Visible collapses to the summary
// while Inputs keeps the full history, and later checkpoints append above the
// new Head.
func TestCompressionForksNewHead(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New(b, "t1", "ag1")
	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	tr.ExecContext(ctx, UserOp("a"))
	tr.ExecContext(ctx, UserOp("b"))

	if err := c.EmitOutOfBudget(ctx); err != nil {
		t.Fatalf("EmitOutOfBudget: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 3 })

	path := tr.Path()
	assertSequentialIDs(t, path)
	head := path[2]
	if !head.Head || head.OpType != OpCompress {
		t.Errorf("head checkpoint = {Head:%v OpType:%q}, want {true %q}", head.Head, head.OpType, OpCompress)
	}
	if head.Prev != path[1] {
		t.Error("compressed Head does not fork from the previous tip")
	}

	summary := ai.Message{Role: ai.RoleSystem, Content: "a\nb"}
	if got, want := tr.Visible(), []ai.Input{summary}; !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
	if got, want := tr.Inputs(), []ai.Input{userMsg("a"), userMsg("b"), summary}; !reflect.DeepEqual(got, want) {
		t.Errorf("Inputs = %#v, want %#v", got, want)
	}

	// Post-fork input appends above the new Head.
	tr.ExecContext(ctx, UserOp("c"))
	if got, want := tr.Visible(), []ai.Input{summary, userMsg("c")}; !reflect.DeepEqual(got, want) {
		t.Errorf("Visible after fork = %#v, want %#v", got, want)
	}
}

// TestCompressEmptyWindowNoop: the compress op returns the tip unchanged when
// there is nothing to compress, so no checkpoint is created.
func TestCompressEmptyWindowNoop(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New(b, "t1", "ag1")
	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	done := make(chan struct{}, 1)
	if _, err := bus.Subscribe(ctx, b, string(agent.EventOutOfBudget), func(_ context.Context, _ bus.Event[agent.OutOfBudget]) error {
		done <- struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	if err := c.EmitOutOfBudget(ctx); err != nil {
		t.Fatalf("EmitOutOfBudget: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for out_of_budget delivery")
	}

	tr.ExecContext(ctx, UserOp("a"))
	if got := len(tr.Path()); got != 1 {
		t.Fatalf("len(Path) = %d, want 1 (compress must not materialize)", got)
	}
	if got := tr.Path()[0].OpType; got != OpUser {
		t.Errorf("sole checkpoint OpType = %q, want %q", got, OpUser)
	}
	if got, want := tr.Visible(), []ai.Input{userMsg("a")}; !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
}

func recv(t *testing.T, ch <-chan string) string {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event")
		return ""
	}
}

// TestTrackIgnoresOtherAgents: a track is bound to one agent; async bus events
// from other agents on the same tenant bus never touch its chain.
func TestTrackIgnoresOtherAgents(t *testing.T) {
	b := bus.New()
	defer b.Close()

	ag2 := agent.New(b, "t1", "ag2")
	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	delivered := make(chan string, 8)
	if _, err := bus.Subscribe(context.Background(), b, "*", func(_ context.Context, e bus.Event[json.RawMessage]) error {
		delivered <- string(e.Type) + "@" + e.AgentID
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	ctx := context.Background()
	if err := ag2.EmitOutOfBudget(ctx); err != nil {
		t.Fatalf("EmitOutOfBudget: %v", err)
	}
	if _, err := bus.Publish(ctx, b, resource.EventAgentMessage, "ag2", resource.AgentMessage{From: "peer", To: "ag2", Content: "foreign"}); err != nil {
		t.Fatalf("Publish agent message: %v", err)
	}
	if _, err := bus.Publish(ctx, b, resource.EventTimeDelivered, "ag2", resource.TimeDelivered{ID: "t1", Content: "foreign"}); err != nil {
		t.Fatalf("Publish time delivered: %v", err)
	}
	for _, want := range []string{
		"agent.out_of_budget@ag2",
		string(resource.EventAgentMessage) + "@ag2",
		string(resource.EventTimeDelivered) + "@ag2",
	} {
		if got := recv(t, delivered); got != want {
			t.Fatalf("probe = %q, want %q", got, want)
		}
	}
	if n := len(tr.Path()); n != 0 {
		t.Fatalf("track grew to %d checkpoints from foreign events, want 0", n)
	}

	// Positive control: the bound agent's async notifications do land.
	if _, err := bus.Publish(ctx, b, resource.EventAgentMessage, "ag1", resource.AgentMessage{From: "peer", To: "ag1", Content: "mine"}); err != nil {
		t.Fatalf("Publish own agent message: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 1 })
	if got := tr.Path()[0].OpType; got != OpNotification {
		t.Errorf("OpType = %q, want %q", got, OpNotification)
	}
}

// TestExecCustomOp: ExecContext is the extension point for custom ops — the track
// links and stamps the produced checkpoint, while an op returning the tip or
// nil leaves the chain unchanged.
func TestExecCustomOp(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	tr.ExecContext(ctx, func(prev *Checkpoint) *Checkpoint {
		if prev != nil {
			t.Errorf("prev = %v, want nil on an empty track", prev)
		}
		return &Checkpoint{OpType: OpSystem, Payload: ai.Message{Role: ai.RoleSystem, Content: "rules"}}
	})
	tr.ExecContext(ctx, UserOp("x"))

	// No-op ops must not grow or mutate the chain.
	tip := tr.Path()[1]
	tr.ExecContext(ctx, func(prev *Checkpoint) *Checkpoint { return prev })
	tr.ExecContext(ctx, func(*Checkpoint) *Checkpoint { return nil })
	if path := tr.Path(); len(path) != 2 || path[1] != tip {
		t.Fatalf("chain changed by no-op ops: len = %d, want 2", len(path))
	}

	want := []ai.Input{ai.Message{Role: ai.RoleSystem, Content: "rules"}, userMsg("x")}
	if got := tr.Visible(); !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
}

// TestTrackIgnoresSyncBusEvents verifies that EventUserInput, EventInstructions,
// and EventSkills emitted for observability/audit never duplicate loop-committed
// checkpoints, while genuinely async notifications still fold behind the closing
// assistant message.
func TestTrackIgnoresSyncBusEvents(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New(b, "t1", "ag1")
	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	tr.ExecContext(ctx, SystemOp("base"))
	tr.ExecContext(ctx, SkillsOp("skills"))
	tr.ExecContext(ctx, UserOp("hello"))
	if err := c.EmitInstructions(ctx, "base"); err != nil {
		t.Fatalf("EmitInstructions: %v", err)
	}
	if err := c.EmitSkills(ctx, "skills"); err != nil {
		t.Fatalf("EmitSkills: %v", err)
	}
	if err := c.EmitUserInput(ctx, "hello"); err != nil {
		t.Fatalf("EmitUserInput: %v", err)
	}
	if _, err := bus.Publish(ctx, b, resource.EventAgentMessage, "ag1", resource.AgentMessage{From: "peer", To: "ag1", Content: "ping"}); err != nil {
		t.Fatalf("Publish agent message: %v", err)
	}
	if _, err := bus.Publish(ctx, b, resource.EventTimeDelivered, "ag1", resource.TimeDelivered{ID: "tm1", Content: "tick"}); err != nil {
		t.Fatalf("Publish time delivered: %v", err)
	}

	// Close the turn so async notifications flush behind the assistant reply.
	tr.ExecContext(ctx, ModelOp(ai.Message{Role: ai.RoleAssistant, Content: "ack"}))
	waitFor(t, func() bool { return len(tr.Path()) == 6 })

	path := tr.Path()
	wantOps := []OpType{OpSystem, OpSkills, OpUser, OpModel, OpNotification, OpNotification}
	for i, want := range wantOps {
		if path[i].OpType != want {
			t.Errorf("path[%d].OpType = %q, want %q", i, path[i].OpType, want)
		}
	}
}

// TestTrackCloseCleanup verifies that Close removes all bus subscriptions,
// unregisters the bus OnClose hook, stops the checkpoint emitter goroutine,
// is idempotent, and NewTrack on a closed bus returns bus.ErrClosed.
func TestTrackCloseCleanup(t *testing.T) {
	b := bus.New()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}

	ctx := context.Background()
	tr.ExecContext(ctx, UserOp("before-close"))
	if len(tr.Path()) != 1 {
		t.Fatalf("len(Path) = %d, want 1", len(tr.Path()))
	}

	tr.Close()
	tr.Close() // idempotent

	// Verify the unregClose hook was cleared.
	tr.mu.RLock()
	hasCloseHook := tr.unregClose != nil
	hasUnsubs := len(tr.unsubs) > 0
	tr.mu.RUnlock()
	if hasCloseHook || hasUnsubs {
		t.Fatalf("Close left hooks registered: unregClose=%v unsubs=%v", hasCloseHook, hasUnsubs)
	}

	// Publish async events after Close and synchronize via a trailing sentinel
	// on the same agent queue to prove the bus worker processed them all.
	done := make(chan struct{}, 1)
	unsub, err := bus.Subscribe(ctx, b, "test.sentinel", func(_ context.Context, _ bus.Event[struct{}]) error {
		done <- struct{}{}
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe sentinel: %v", err)
	}
	defer unsub()

	if _, err := bus.Publish(ctx, b, resource.EventAgentMessage, "ag1", resource.AgentMessage{To: "ag1", Content: "ignored"}); err != nil {
		t.Fatalf("Publish agent message: %v", err)
	}
	if _, err := bus.Publish(ctx, b, "test.sentinel", "ag1", struct{}{}); err != nil {
		t.Fatalf("Publish sentinel: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("sentinel not processed within 2s")
	}

	if got := len(tr.Path()); got != 1 {
		t.Fatalf("len(Path) after Close = %d, want 1", got)
	}

	// Closing the bus afterward must succeed cleanly, and NewTrack on a closed
	// bus must fail with bus.ErrClosed without leaking a goroutine.
	_ = b.Close()
	if _, err := NewTrack(b, "ag2"); !errors.Is(err, bus.ErrClosed) {
		t.Fatalf("NewTrack on closed bus err = %v, want bus.ErrClosed", err)
	}
}
