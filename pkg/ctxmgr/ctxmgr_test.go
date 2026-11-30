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

// TestTrackFollowsUserInput covers the full chain: the agent context emits
// EventUserInput on the tenant bus and the track folds the published user
// messages back into history items, in per-agent FIFO order.
func TestTrackFollowsUserInput(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New("t1", "ag1", b)
	tr := NewTrack(b, "ag1")

	ctx := context.Background()
	for _, content := range []string{"hello", "world"} {
		if err := c.EmitUserInput(ctx, content); err != nil {
			t.Fatalf("EmitUserInput(%q): %v", content, err)
		}
	}

	waitFor(t, func() bool { return len(tr.Path()) == 2 })

	path := tr.Path()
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

	tr := NewTrack(b, "ag1")
	for name, got := range map[string][]ai.Input{"Visible": tr.Visible(), "Inputs": tr.Inputs()} {
		if got == nil || len(got) != 0 {
			t.Errorf("%s = %#v, want empty non-nil slice", name, got)
		}
	}
}

// TestCompressionForksNewHead: EventOutOfBudget runs the compress op, folding
// the visible window into a Head checkpoint; Visible collapses to the summary
// while Inputs keeps the full history, and later events append above the new
// Head.
func TestCompressionForksNewHead(t *testing.T) {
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
	if err := c.EmitUserInput(ctx, "c"); err != nil {
		t.Fatalf("EmitUserInput(%q): %v", "c", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 4 })
	if got, want := tr.Visible(), []ai.Input{summary, userMsg("c")}; !reflect.DeepEqual(got, want) {
		t.Errorf("Visible after fork = %#v, want %#v", got, want)
	}
}

// TestCompressEmptyWindowNoop: the compress op returns the tip unchanged when
// there is nothing to compress, so no checkpoint is created. Same-agent
// serial delivery guarantees the no-op ran before the next user op lands.
func TestCompressEmptyWindowNoop(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New("t1", "ag1", b)
	tr := NewTrack(b, "ag1")

	ctx := context.Background()
	if err := c.EmitOutOfBudget(ctx); err != nil {
		t.Fatalf("EmitOutOfBudget: %v", err)
	}
	if err := c.EmitUserInput(ctx, "a"); err != nil {
		t.Fatalf("EmitUserInput: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 1 })

	if got := tr.Path()[0].OpType; got != OpUser {
		t.Errorf("sole checkpoint OpType = %q, want %q (compress must not materialize)", got, OpUser)
	}
	if got, want := tr.Visible(), []ai.Input{userMsg("a")}; !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
}

// recv fails unless an event arrives within the deadline.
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

// TestTrackIgnoresOtherAgents: a track is bound to one agent; events from
// other agents on the same tenant bus never touch its chain. The probe
// subscribes after the track, and dispatch invokes subscribers in
// registration order on the agent's serial queue — so once the probe observes
// an event, the track's handler for it has already run.
func TestTrackIgnoresOtherAgents(t *testing.T) {
	b := bus.New()
	defer b.Close()

	ag1 := agent.New("t1", "ag1", b)
	ag2 := agent.New("t1", "ag2", b)
	tr := NewTrack(b, "ag1")

	delivered := make(chan string, 8)
	bus.Subscribe(b, "agent.*", func(_ context.Context, e bus.Event[json.RawMessage]) error {
		delivered <- string(e.Type) + "@" + e.AgentID
		return nil
	})

	ctx := context.Background()
	if err := ag2.EmitUserInput(ctx, "intruder"); err != nil {
		t.Fatalf("EmitUserInput: %v", err)
	}
	if err := ag2.EmitOutOfBudget(ctx); err != nil {
		t.Fatalf("EmitOutOfBudget: %v", err)
	}
	if err := ag2.EmitInstructions(ctx, "foreign instructions"); err != nil {
		t.Fatalf("EmitInstructions: %v", err)
	}
	if err := ag2.EmitSkills(ctx, "foreign section"); err != nil {
		t.Fatalf("EmitSkills: %v", err)
	}
	for _, want := range []string{
		"agent.user_input@ag2", "agent.out_of_budget@ag2",
		"agent.instructions@ag2", "agent.skills@ag2",
	} {
		if got := recv(t, delivered); got != want {
			t.Fatalf("probe = %q, want %q", got, want)
		}
	}
	if n := len(tr.Path()); n != 0 {
		t.Fatalf("track grew to %d checkpoints from foreign events, want 0", n)
	}

	// Positive control: the bound agent's events do land.
	if err := ag1.EmitUserInput(ctx, "mine"); err != nil {
		t.Fatalf("EmitUserInput: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 1 })
	if got, want := tr.Visible(), []ai.Input{userMsg("mine")}; !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
}

// TestExecCustomOp: Exec is the extension point for custom ops — the track
// links and stamps the produced checkpoint, while an op returning the tip or
// nil leaves the chain unchanged.
func TestExecCustomOp(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New("t1", "ag1", b)
	tr := NewTrack(b, "ag1")

	tr.Exec(func(prev *Checkpoint) *Checkpoint {
		if prev != nil {
			t.Errorf("prev = %v, want nil on an empty track", prev)
		}
		return &Checkpoint{OpType: OpSystem, Payload: ai.Message{Role: ai.RoleSystem, Content: "rules"}}
	})

	if err := c.EmitUserInput(context.Background(), "x"); err != nil {
		t.Fatalf("EmitUserInput: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 2 })

	// No-op ops must not grow or mutate the chain.
	tip := tr.Path()[1]
	tr.Exec(func(prev *Checkpoint) *Checkpoint { return prev })
	tr.Exec(func(*Checkpoint) *Checkpoint { return nil })
	if path := tr.Path(); len(path) != 2 || path[1] != tip {
		t.Fatalf("chain changed by no-op ops: len = %d, want 2", len(path))
	}

	want := []ai.Input{ai.Message{Role: ai.RoleSystem, Content: "rules"}, userMsg("x")}
	if got := tr.Visible(); !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
}

// TestSystemOp: the system op appends a system prompt checkpoint, is a no-op
// when the tip already carries the identical prompt, and appends again once
// other checkpoints intervene or the prompt changes.
func TestSystemOp(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr := NewTrack(b, "ag1")

	tr.Exec(SystemOp("rules v1"))
	tr.Exec(SystemOp("rules v1")) // identical at tip: no-op
	tr.Exec(userOp(userMsg("x")))
	tr.Exec(SystemOp("rules v1")) // tip moved: appends again
	tr.Exec(SystemOp("rules v2")) // changed prompt: appends

	path := tr.Path()
	assertSequentialIDs(t, path)
	if len(path) != 4 {
		t.Fatalf("path len = %d, want 4", len(path))
	}
	for _, i := range []int{0, 2, 3} {
		if path[i].OpType != OpSystem {
			t.Errorf("path[%d].OpType = %q, want %q", i, path[i].OpType, OpSystem)
		}
	}
	want := []ai.Input{
		ai.Message{Role: ai.RoleSystem, Content: "rules v1"},
		userMsg("x"),
		ai.Message{Role: ai.RoleSystem, Content: "rules v1"},
		ai.Message{Role: ai.RoleSystem, Content: "rules v2"},
	}
	if got := tr.Visible(); !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
}

// TestSystemOpEmptyPanics: an empty prompt is a programming error.
func TestSystemOpEmptyPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("SystemOp(\"\") did not panic")
		}
	}()
	SystemOp("")
}

// TestInjectOp: produce runs at execution time with the current tip, so the
// injected payload reflects state at injection; a nil payload injects
// nothing.
func TestInjectOp(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr := NewTrack(b, "ag1")
	tr.Exec(userOp(userMsg("x")))

	// Dynamic: the payload derives from chain state at execution time.
	tr.Exec(InjectOp(func(prev *Checkpoint) ai.Input {
		if prev == nil || prev.OpType != OpUser {
			t.Errorf("prev = %+v, want the user checkpoint tip", prev)
		}
		return ai.Message{Role: ai.RoleSystem, Content: "n=1"}
	}))

	// Same op shape, fresh value: not deduplicated like SystemOp.
	tr.Exec(InjectOp(func(*Checkpoint) ai.Input {
		return ai.Message{Role: ai.RoleSystem, Content: "n=2"}
	}))

	// nil payload is the no-op escape hatch.
	tr.Exec(InjectOp(func(*Checkpoint) ai.Input { return nil }))

	path := tr.Path()
	assertSequentialIDs(t, path)
	if len(path) != 3 {
		t.Fatalf("path len = %d, want 3", len(path))
	}
	for _, i := range []int{1, 2} {
		if path[i].OpType != OpInject {
			t.Errorf("path[%d].OpType = %q, want %q", i, path[i].OpType, OpInject)
		}
	}
	want := []ai.Input{
		userMsg("x"),
		ai.Message{Role: ai.RoleSystem, Content: "n=1"},
		ai.Message{Role: ai.RoleSystem, Content: "n=2"},
	}
	if got := tr.Visible(); !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
}

// TestInjectOpNilPanics: a nil produce is a programming error.
func TestInjectOpNilPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("InjectOp(nil) did not panic")
		}
	}()
	InjectOp(nil)
}

// TestRegisterProducerPanics: empty name, nil produce and duplicate names
// are programming errors.
func TestRegisterProducerPanics(t *testing.T) {
	noop := func(*Checkpoint) ai.Input { return nil }
	for name, tc := range map[string]struct {
		producerName string
		produce      func(*Checkpoint) ai.Input
	}{
		"empty name":  {"", noop},
		"nil produce": {"p", nil},
		"duplicate":   {"dup", noop},
	} {
		t.Run(name, func(t *testing.T) {
			b := bus.New()
			defer b.Close()
			tr := NewTrack(b, "ag1")
			tr.RegisterProducer("dup", noop)
			defer func() {
				if recover() == nil {
					t.Fatal("RegisterProducer did not panic")
				}
			}()
			tr.RegisterProducer(tc.producerName, tc.produce)
		})
	}
}

// TestTrackSeedsStartup: the startup events assemble the chain — the
// instructions event executes a system op, the skills event a skills op, and
// later user input lands on top, all in per-agent FIFO order.
func TestTrackSeedsStartup(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New("t1", "ag1", b)
	tr := NewTrack(b, "ag1")

	ctx := context.Background()
	if err := c.EmitInstructions(ctx, "base instructions"); err != nil {
		t.Fatalf("EmitInstructions: %v", err)
	}
	if err := c.EmitSkills(ctx, "project section"); err != nil {
		t.Fatalf("EmitSkills: %v", err)
	}
	if err := c.EmitUserInput(ctx, "hello"); err != nil {
		t.Fatalf("EmitUserInput: %v", err)
	}

	waitFor(t, func() bool { return len(tr.Path()) == 3 })

	path := tr.Path()
	assertSequentialIDs(t, path)
	for i, want := range []OpType{OpSystem, OpSkills, OpUser} {
		if path[i].OpType != want {
			t.Errorf("path[%d].OpType = %q, want %q", i, path[i].OpType, want)
		}
	}

	sysMsg := func(content string) ai.Message { return ai.Message{Role: ai.RoleSystem, Content: content} }
	want := []ai.Input{sysMsg("base instructions"), sysMsg("project section"), userMsg("hello")}
	if got := tr.Visible(); !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
	if got := tr.Inputs(); !reflect.DeepEqual(got, want) {
		t.Errorf("Inputs = %#v, want %#v", got, want)
	}
}

// TestSkillsEventEmptySectionNoop: a skills event carrying an empty section —
// the .agents scan found nothing — leaves the chain unchanged. Same-agent
// serial delivery guarantees the no-op ran before the user op lands.
func TestSkillsEventEmptySectionNoop(t *testing.T) {
	b := bus.New()
	defer b.Close()

	c := agent.New("t1", "ag1", b)
	tr := NewTrack(b, "ag1")

	ctx := context.Background()
	if err := c.EmitSkills(ctx, ""); err != nil {
		t.Fatalf("EmitSkills: %v", err)
	}
	if err := c.EmitUserInput(ctx, "x"); err != nil {
		t.Fatalf("EmitUserInput: %v", err)
	}
	waitFor(t, func() bool { return len(tr.Path()) == 1 })
	if got, want := tr.Visible(), []ai.Input{userMsg("x")}; !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v (no empty skills checkpoint)", got, want)
	}
}
