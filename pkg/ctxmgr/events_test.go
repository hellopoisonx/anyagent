package ctxmgr

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"anyagent/pkg/agent"
	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
)

// recvAssembled fails unless a reply arrives within the deadline.
func recvAssembled(t *testing.T, ch <-chan bus.Event[Assembled]) bus.Event[Assembled] {
	t.Helper()
	select {
	case e := <-ch:
		return e
	case <-time.After(2 * time.Second):
		t.Fatal("no assembled reply within 2s")
		return bus.Event[Assembled]{}
	}
}

// probeCtxmgr observes every ctxmgr event. The probe must subscribe after
// NewTrack: dispatch invokes subscribers in registration order on the
// agent's serial queue, so once the probe observes an event the track's
// handler for it has already run.
func probeCtxmgr(b *bus.Bus) chan string {
	probe := make(chan string, 16)
	bus.Subscribe(b, "ctxmgr.*", func(_ context.Context, e bus.Event[json.RawMessage]) error {
		probe <- string(e.Type) + "@" + e.AgentID
		return nil
	})
	return probe
}

// TestSystemCommand: the EventSystem command executes a system op; the tip
// idempotency of SystemOp applies to bus commands too.
func TestSystemCommand(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr := NewTrack(b, "ag1")
	probe := probeCtxmgr(b)

	ctx := context.Background()
	for _, content := range []string{"rules", "rules", "rules v2"} {
		if _, err := PublishSystem(ctx, b, "ag1", content); err != nil {
			t.Fatalf("PublishSystem(%q): %v", content, err)
		}
	}
	for range 3 {
		if got, want := recv(t, probe), string(EventSystem)+"@ag1"; got != want {
			t.Fatalf("probe = %q, want %q", got, want)
		}
	}

	path := tr.Path()
	if len(path) != 2 {
		t.Fatalf("path length = %d, want 2 (duplicate command must be a no-op)", len(path))
	}
	assertSequentialIDs(t, path)
	want := []ai.Input{
		ai.Message{Role: ai.RoleSystem, Content: "rules"},
		ai.Message{Role: ai.RoleSystem, Content: "rules v2"},
	}
	if got := tr.Visible(); !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
}

// TestSystemCommandEmptyRejected: an empty content is a programming error;
// over the bus it becomes a handler error and leaves the chain unchanged.
func TestSystemCommandEmptyRejected(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr := NewTrack(b, "ag1")
	probe := probeCtxmgr(b)

	if _, err := PublishSystem(context.Background(), b, "ag1", ""); err != nil {
		t.Fatalf("PublishSystem: %v", err)
	}
	recv(t, probe) // the track's handler has run once the probe observes it
	if n := len(tr.Path()); n != 0 {
		t.Fatalf("track grew to %d checkpoints from an empty command, want 0", n)
	}
}

// TestCompressCommand: the EventCompress command forks the chain at a new
// Head, exactly like the EventOutOfBudget path.
func TestCompressCommand(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New("t1", "ag1", b)
	tr := NewTrack(b, "ag1")

	ctx := context.Background()
	for _, content := range []string{"a", "b"} {
		if err := c.EmitUserInput(ctx, content); err != nil {
			t.Fatalf("EmitUserInput(%q): %v", content, err)
		}
	}
	waitFor(t, func() bool { return len(tr.Path()) == 2 })

	if _, err := PublishCompress(ctx, b, "ag1"); err != nil {
		t.Fatalf("PublishCompress: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 3 })

	head := tr.Path()[2]
	if !head.Head || head.OpType != OpCompress {
		t.Errorf("head checkpoint = {Head:%v OpType:%q}, want {true %q}", head.Head, head.OpType, OpCompress)
	}
	summary := []ai.Input{ai.Message{Role: ai.RoleSystem, Content: "a\nb"}}
	if got := tr.Visible(); !reflect.DeepEqual(got, summary) {
		t.Errorf("Visible = %#v, want %#v", got, summary)
	}
	if got, want := tr.Inputs(), []ai.Input{userMsg("a"), userMsg("b"), summary[0]}; !reflect.DeepEqual(got, want) {
		t.Errorf("Inputs = %#v, want %#v", got, want)
	}
}

// TestInjectCommand: the EventInject command executes an inject op with the
// registered producer; produce runs at execution time with the current tip,
// so the injected payload reflects chain state at injection, and a nil
// payload injects nothing.
func TestInjectCommand(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New("t1", "ag1", b)
	tr := NewTrack(b, "ag1")
	probe := probeCtxmgr(b)

	ctx := context.Background()
	if err := c.EmitUserInput(ctx, "q1"); err != nil {
		t.Fatalf("EmitUserInput: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 1 })

	var sawPrev *Checkpoint
	tr.RegisterProducer("after-tip", func(prev *Checkpoint) ai.Input {
		sawPrev = prev
		return ai.Message{Role: ai.RoleSystem, Content: "after " + prev.Payload.(ai.Message).Content}
	})
	tr.RegisterProducer("noop", func(*Checkpoint) ai.Input { return nil })

	if _, err := PublishInject(ctx, b, "ag1", "after-tip"); err != nil {
		t.Fatalf("PublishInject: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 2 })

	if sawPrev == nil || sawPrev.OpType != OpUser {
		t.Errorf("produce prev = %+v, want the user checkpoint tip", sawPrev)
	}
	tip := tr.Path()[1]
	if tip.OpType != OpInject {
		t.Errorf("tip OpType = %q, want %q", tip.OpType, OpInject)
	}
	want := ai.Message{Role: ai.RoleSystem, Content: "after q1"}
	if got := tip.Payload; !reflect.DeepEqual(got, want) {
		t.Errorf("tip Payload = %#v, want %#v", got, want)
	}

	// A nil payload is the no-op escape hatch, over the bus too. The probe
	// observes the second command only after the track's handler ran.
	if _, err := PublishInject(ctx, b, "ag1", "noop"); err != nil {
		t.Fatalf("PublishInject(noop): %v", err)
	}
	for range 2 {
		if got, want := recv(t, probe), string(EventInject)+"@ag1"; got != want {
			t.Fatalf("probe = %q, want %q", got, want)
		}
	}
	if n := len(tr.Path()); n != 2 {
		t.Fatalf("track grew to %d checkpoints from a nil-payload inject, want 2", n)
	}
}

// TestInjectCommandUnknownRejected: an unregistered producer name is a
// handler error and leaves the chain unchanged.
func TestInjectCommandUnknownRejected(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr := NewTrack(b, "ag1")
	probe := probeCtxmgr(b)

	if _, err := PublishInject(context.Background(), b, "ag1", "ghost"); err != nil {
		t.Fatalf("PublishInject: %v", err)
	}
	recv(t, probe) // the track's handler has run once the probe observes it
	if n := len(tr.Path()); n != 0 {
		t.Fatalf("track grew to %d checkpoints from an unknown-producer command, want 0", n)
	}
}

// TestAssembleRoundTrip: an EventAssemble query is answered with an
// EventContextAssembled reply carrying the chain snapshot taken at
// query-processing time, correlated by the request's trace ID. Full selects
// the agent-side history, false the LLM-visible window above the Head.
func TestAssembleRoundTrip(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New("t1", "ag1", b)
	tr := NewTrack(b, "ag1")

	replies := make(chan bus.Event[Assembled], 4)
	bus.Subscribe(b, string(EventContextAssembled), func(_ context.Context, e bus.Event[Assembled]) error {
		replies <- e
		return nil
	})

	ctx := context.Background()
	if err := c.EmitInstructions(ctx, "base"); err != nil {
		t.Fatalf("EmitInstructions: %v", err)
	}
	if err := c.EmitUserInput(ctx, "q1"); err != nil {
		t.Fatalf("EmitUserInput: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 2 })

	visible := []ai.Input{
		ai.Message{Role: ai.RoleSystem, Content: "base"},
		userMsg("q1"),
	}
	if _, err := PublishAssemble(bus.WithTrace(ctx, "trace-1"), b, "ag1", false); err != nil {
		t.Fatalf("PublishAssemble: %v", err)
	}
	e := recvAssembled(t, replies)
	if e.AgentID != "ag1" || e.TraceID != "trace-1" {
		t.Errorf("reply = {AgentID:%q TraceID:%q}, want {ag1 trace-1}", e.AgentID, e.TraceID)
	}
	if e.Payload.Full {
		t.Error("reply Full = true, want false")
	}
	if !reflect.DeepEqual(e.Payload.Inputs, visible) {
		t.Errorf("reply Inputs = %#v, want %#v", e.Payload.Inputs, visible)
	}

	// After a compression fork, Full still reaches below the Head.
	if _, err := PublishCompress(ctx, b, "ag1"); err != nil {
		t.Fatalf("PublishCompress: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 3 })
	if _, err := PublishAssemble(ctx, b, "ag1", true); err != nil {
		t.Fatalf("PublishAssemble(full): %v", err)
	}
	e = recvAssembled(t, replies)
	full := append(visible, ai.Message{Role: ai.RoleSystem, Content: "base\nq1"})
	if !e.Payload.Full {
		t.Error("reply Full = false, want true")
	}
	if !reflect.DeepEqual(e.Payload.Inputs, full) {
		t.Errorf("reply Inputs = %#v, want %#v", e.Payload.Inputs, full)
	}
}

// TestCommandsIgnoreOtherAgents: ctxmgr commands and queries from other
// agents on the same tenant bus never touch the bound track. The probe
// subscribes after the track, so observed events are already processed.
func TestCommandsIgnoreOtherAgents(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr := NewTrack(b, "ag1")
	probe := probeCtxmgr(b)

	ctx := context.Background()
	if _, err := PublishSystem(ctx, b, "ag2", "foreign"); err != nil {
		t.Fatalf("PublishSystem: %v", err)
	}
	if _, err := PublishCompress(ctx, b, "ag2"); err != nil {
		t.Fatalf("PublishCompress: %v", err)
	}
	if _, err := PublishInject(ctx, b, "ag2", "foreign"); err != nil {
		t.Fatalf("PublishInject: %v", err)
	}
	for range 3 {
		recv(t, probe)
	}
	if n := len(tr.Path()); n != 0 {
		t.Fatalf("track grew to %d checkpoints from foreign commands, want 0", n)
	}

	// Positive control: the bound agent's commands do land.
	if _, err := PublishSystem(ctx, b, "ag1", "mine"); err != nil {
		t.Fatalf("PublishSystem: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 1 })
}

// TestAssembledJSONRoundTrip: the reply payload survives the wire form —
// Inputs decodes through the kind-tagged envelope, so non-Message history
// items (tool calls, reasoning) keep their concrete types.
func TestAssembledJSONRoundTrip(t *testing.T) {
	want := Assembled{
		Full: true,
		Inputs: []ai.Input{
			ai.Message{Role: ai.RoleAssistant, Content: "calling"},
			ai.ToolCall{CallID: "c1", Name: "search", Arguments: `{"q":"x"}`},
			ai.ToolResult{CallID: "c1", Output: "found"},
			ai.Reasoning{ID: "r1", Content: "cot"},
		},
	}
	data, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var got Assembled
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("round trip = %#v, want %#v", got, want)
	}
}
