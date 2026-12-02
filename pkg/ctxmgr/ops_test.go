package ctxmgr

import (
	"context"
	"reflect"
	"testing"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
)

func TestSystemOp(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	tr.ExecContext(ctx, SystemOp("rules v1"))
	tr.ExecContext(ctx, SystemOp("rules v1")) // identical at tip: no-op
	tr.ExecContext(ctx, UserOp("x"))
	tr.ExecContext(ctx, SystemOp("rules v1")) // tip moved: appends again
	tr.ExecContext(ctx, SystemOp("rules v2")) // changed prompt: appends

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

func TestSkillsOp(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	tr.ExecContext(ctx, SkillsOp("")) // empty section: no-op
	if len(tr.Path()) != 0 {
		t.Fatalf("empty SkillsOp grew path to %d", len(tr.Path()))
	}
	tr.ExecContext(ctx, SkillsOp("project v1"))
	tr.ExecContext(ctx, SkillsOp("project v1")) // identical at tip: no-op
	tr.ExecContext(ctx, SkillsOp("project v2"))

	path := tr.Path()
	if len(path) != 2 {
		t.Fatalf("path len = %d, want 2", len(path))
	}
	want := []ai.Input{
		ai.Message{Role: ai.RoleSystem, Content: "project v1"},
		ai.Message{Role: ai.RoleSystem, Content: "project v2"},
	}
	if got := tr.Visible(); !reflect.DeepEqual(got, want) {
		t.Errorf("Visible = %#v, want %#v", got, want)
	}
}

func TestInjectOp(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tr, err := NewTrack(b, "ag1")
	if err != nil {
		t.Fatalf("NewTrack: %v", err)
	}
	defer tr.Close()

	ctx := context.Background()
	tr.ExecContext(ctx, UserOp("x"))

	// Dynamic: the payload derives from chain state at execution time.
	tr.ExecContext(ctx, InjectOp(func(prev *Checkpoint) ai.Input {
		if prev == nil || prev.OpType != OpUser {
			t.Errorf("prev = %+v, want the user checkpoint tip", prev)
		}
		return ai.Message{Role: ai.RoleSystem, Content: "n=1"}
	}))

	// Same op shape, fresh value: not deduplicated like SystemOp.
	tr.ExecContext(ctx, InjectOp(func(*Checkpoint) ai.Input {
		return ai.Message{Role: ai.RoleSystem, Content: "n=2"}
	}))

	// nil payload is the no-op escape hatch.
	tr.ExecContext(ctx, InjectOp(func(*Checkpoint) ai.Input { return nil }))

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

func TestOpPreconditionsPanic(t *testing.T) {
	cases := []struct {
		name string
		fn   func()
	}{
		{"SystemOp empty", func() { SystemOp("") }},
		{"InjectOp nil", func() { InjectOp(nil) }},
		{"ModelOp nil", func() { ModelOp(nil) }},
		{"ToolResultOp empty CallID", func() { ToolResultOp(ai.ToolResult{}, "") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("%s did not panic", tc.name)
				}
			}()
			tc.fn()
		})
	}
}
