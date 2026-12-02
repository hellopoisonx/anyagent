package ctxmgr

import (
	"context"
	"strings"
	"testing"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/tools"
)

// TestTrackFollowsToolCompletion: an asynchronous tool invocation's
// completion event folds into the bound agent's chain as a tool result
// checkpoint carrying a notification message.
func TestTrackFollowsToolCompletion(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	if _, err := bus.Publish(context.Background(), b, tools.EventCompleted, "ag1",
		tools.Completed{InvocationID: "inv_1", CallID: "c1", Name: "bash", Output: "done"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	waitFor(t, func() bool { return len(tr.Path()) == 1 })

	cp := tr.Path()[0]
	if cp.OpType != OpToolResult {
		t.Errorf("OpType = %q, want %q", cp.OpType, OpToolResult)
	}
	msg, ok := cp.Payload.(ai.Message)
	if !ok {
		t.Fatalf("payload = %T, want ai.Message", cp.Payload)
	}
	if msg.Role != ai.RoleNotification {
		t.Errorf("role = %q, want %q", msg.Role, ai.RoleNotification)
	}
	if !strings.Contains(msg.Content, "inv_1") || !strings.Contains(msg.Content, "done") {
		t.Errorf("content %q lacks invocation ID and output", msg.Content)
	}
	if got := tr.Visible(); len(got) != 1 {
		t.Errorf("Visible = %d items, want 1", len(got))
	}
}

// TestTrackHoldsCompletionUntilTurnCloses: a completion arriving mid-turn —
// the placeholder tool result is the chain tip, the closing assistant
// message has not landed — is held back, then flushed behind that message
// once it lands, so the next assemble replays it to the model.
func TestTrackHoldsCompletionUntilTurnCloses(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	tr.ExecContext(ctx, UserOp("run it"))
	tr.ExecContext(ctx, ModelOp(ai.ToolCall{CallID: "c1", Name: "glob", Arguments: "{}"}))
	tr.ExecContext(ctx, ToolResultOp(ai.ToolResult{CallID: "c1", Output: "async accepted"}, "inv_1"))

	// The probe subscribes after the track, so observing the event means
	// the track's handler has already run.
	probe := make(chan struct{}, 1)
	if _, err := bus.Subscribe(ctx, b, string(tools.EventCompleted), func(_ context.Context, e bus.Event[tools.Completed]) error {
		probe <- struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := bus.Publish(ctx, b, tools.EventCompleted, "ag1",
		tools.Completed{InvocationID: "inv_1", CallID: "c1", Name: "glob", Output: "a.sh"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	<-probe

	if got := len(tr.Path()); got != 3 {
		t.Fatalf("chain length = %d, want 3 (completion held back mid-turn)", got)
	}
	if n := tr.PendingNotifications(); n != 1 {
		t.Errorf("PendingNotifications = %d, want 1", n)
	}

	tr.ExecContext(ctx, ModelOp(ai.Message{Role: ai.RoleAssistant, Content: "waiting"}))
	path := tr.Path()
	if len(path) != 5 {
		t.Fatalf("chain length = %d, want 5 (notification flushed behind the assistant message)", len(path))
	}
	if m, ok := path[3].Payload.(ai.Message); !ok || m.Role != ai.RoleAssistant || m.Content != "waiting" {
		t.Errorf("checkpoint 3 = %#v, want the assistant message", path[3].Payload)
	}
	cp := path[4]
	if cp.OpType != OpToolResult {
		t.Errorf("OpType = %q, want %q", cp.OpType, OpToolResult)
	}
	msg, ok := cp.Payload.(ai.Message)
	if !ok {
		t.Fatalf("payload = %T, want ai.Message", cp.Payload)
	}
	if msg.Role != ai.RoleNotification {
		t.Errorf("role = %q, want %q", msg.Role, ai.RoleNotification)
	}
	if want := "async tool result arrived: glob (invocation inv_1)\na.sh"; msg.Content != want {
		t.Errorf("content = %q, want %q", msg.Content, want)
	}
	// Flushed behind the last assistant message: unseen by the model.
	if n := tr.PendingNotifications(); n != 1 {
		t.Errorf("PendingNotifications after flush = %d, want 1", n)
	}
	// The model's next answer (a new assistant message) consumes it.
	tr.ExecContext(ctx, ModelOp(ai.Message{Role: ai.RoleAssistant, Content: "final"}))
	if n := tr.PendingNotifications(); n != 0 {
		t.Errorf("PendingNotifications after answer = %d, want 0", n)
	}
}

// TestTrackAppendsCompletionAfterClosedTurn: a completion arriving once the
// chain tip is the turn-closing assistant message enters the chain
// directly, behind that message.
func TestTrackAppendsCompletionAfterClosedTurn(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	tr.ExecContext(ctx, UserOp("hi"))
	tr.ExecContext(ctx, ModelOp(ai.Message{Role: ai.RoleAssistant, Content: "answer"}))

	probe := make(chan struct{}, 1)
	if _, err := bus.Subscribe(ctx, b, string(tools.EventCompleted), func(_ context.Context, e bus.Event[tools.Completed]) error {
		probe <- struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := bus.Publish(ctx, b, tools.EventCompleted, "ag1",
		tools.Completed{InvocationID: "inv_2", CallID: "c2", Name: "bash", Output: "done"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	<-probe

	path := tr.Path()
	if len(path) != 3 {
		t.Fatalf("chain length = %d, want 3 (appended behind the assistant message)", len(path))
	}
	if m, ok := path[2].Payload.(ai.Message); !ok || m.Role != ai.RoleNotification {
		t.Errorf("tip payload = %#v, want a notification message", path[2].Payload)
	}
	if n := tr.PendingNotifications(); n != 1 {
		t.Errorf("PendingNotifications = %d, want 1", n)
	}
}

// TestPendingInvocationIDs: the status-bar ID list covers exactly the
// invocations whose results the model has not received — placeholders folded
// with their completion still in flight, and outcomes held back mid-turn. Once
// the completion folds and flushes behind the closing assistant message the
// list is empty, even though PendingNotifications still counts the undelivered
// notification.
func TestPendingInvocationIDs(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	tr.ExecContext(ctx, UserOp("hi"))

	// Phase 1: the model made an async call; the placeholder is folded with its
	// typed invocation ID while the completion event has not landed yet.
	tr.ExecContext(ctx, ToolResultOp(ai.ToolResult{CallID: "c1", Output: "async accepted"}, "inv_x1"))
	if got := tr.PendingInvocationIDs(); len(got) != 1 || got[0] != "inv_x1" {
		t.Fatalf("PendingInvocationIDs = %v, want [inv_x1] while the completion is in flight", got)
	}

	// Phase 2: the completion arrives mid-turn and is held back; the
	// invocation must still be listed exactly once (moved open -> held).
	probe := make(chan struct{}, 1)
	if _, err := bus.Subscribe(ctx, b, string(tools.EventCompleted), func(_ context.Context, e bus.Event[tools.Completed]) error {
		probe <- struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := bus.Publish(ctx, b, tools.EventCompleted, "ag1",
		tools.Completed{InvocationID: "inv_x1", CallID: "c1", Name: "bash", Output: "done"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	<-probe
	if got := tr.PendingInvocationIDs(); len(got) != 1 || got[0] != "inv_x1" {
		t.Errorf("PendingInvocationIDs = %v, want [inv_x1] while held back", got)
	}

	// Phase 3: closing the turn flushes it behind the assistant message;
	// the list empties, the notification awaits the next assemble.
	tr.ExecContext(ctx, ModelOp(ai.Message{Role: ai.RoleAssistant, Content: "waiting"}))
	if got := tr.PendingInvocationIDs(); len(got) != 0 {
		t.Errorf("PendingInvocationIDs after flush = %v, want empty", got)
	}
	if n := tr.PendingNotifications(); n != 1 {
		t.Errorf("PendingNotifications after flush = %d, want 1", n)
	}
}

// TestTrackFastAsyncCompletionRace reproduces an async tool completing and
// publishing tools.EventCompleted BEFORE ToolResultOp records the placeholder
// invocation ID in Track.open. The invocation ID must never leak in Track.open.
func TestTrackFastAsyncCompletionRace(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	tr.ExecContext(ctx, UserOp("run fast"))
	tr.ExecContext(ctx, ModelOp(ai.ToolCall{CallID: "c_fast", Name: "bash", Arguments: `{"async":true}`}))

	// Completion arrives BEFORE ToolResultOp executes.
	probe := make(chan struct{}, 1)
	if _, err := bus.Subscribe(ctx, b, string(tools.EventCompleted), func(_ context.Context, _ bus.Event[tools.Completed]) error {
		probe <- struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := bus.Publish(ctx, b, tools.EventCompleted, "ag1",
		tools.Completed{InvocationID: "inv_fast", CallID: "c_fast", Name: "bash", Output: "instant"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	<-probe

	// Now the loop records the placeholder ToolResult with the same invocation ID.
	tr.ExecContext(ctx, ToolResultOp(ai.ToolResult{CallID: "c_fast", Output: "async accepted"}, "inv_fast"))

	// Must appear exactly once (held in pending, not duplicated into open).
	if got := tr.PendingInvocationIDs(); len(got) != 1 || got[0] != "inv_fast" {
		t.Fatalf("PendingInvocationIDs mid-turn = %v, want [inv_fast]", got)
	}

	// Closing the turn flushes the held notification and empties PendingInvocationIDs.
	tr.ExecContext(ctx, ModelOp(ai.Message{Role: ai.RoleAssistant, Content: "waiting"}))
	if got := tr.PendingInvocationIDs(); len(got) != 0 {
		t.Fatalf("PendingInvocationIDs after close = %v, want empty (leaked in open)", got)
	}
	if n := tr.PendingNotifications(); n != 1 {
		t.Errorf("PendingNotifications = %d, want 1", n)
	}
	path := tr.Path()
	last, ok := path[len(path)-1].Payload.(ai.Message)
	if !ok || last.Role != ai.RoleNotification || !strings.Contains(last.Content, "inv_fast") || !strings.Contains(last.Content, "instant") {
		t.Errorf("last checkpoint = %#v, want flushed notification for inv_fast", path[len(path)-1].Payload)
	}
}

// TestTrackIgnoresOtherAgentsToolCompletion: completion events from other
// agents on the same tenant bus never touch the bound agent's chain. The
// probe subscribes after the track, so once it observes the event the
// track's handler has already run.
func TestTrackIgnoresOtherAgentsToolCompletion(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	delivered := make(chan struct{}, 1)
	if _, err := bus.Subscribe(context.Background(), b, string(tools.EventCompleted), func(_ context.Context, e bus.Event[tools.Completed]) error {
		delivered <- struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	if _, err := bus.Publish(context.Background(), b, tools.EventCompleted, "ag2",
		tools.Completed{InvocationID: "inv_9", CallID: "c9", Name: "bash", Output: "intruder"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	<-delivered
	if n := len(tr.Path()); n != 0 {
		t.Errorf("chain length = %d, want 0 (foreign completion ignored)", n)
	}
}
