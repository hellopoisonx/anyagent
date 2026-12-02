package loop

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
	"anyagent/pkg/tools"
)

func TestLoopMultiTurnToolCallAndResourceContext(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tenant := uniqueTenant(t)
	ws := t.TempDir()

	var gotTenant, gotAgent, gotWS string
	var gotBus *bus.Bus
	registerTenantTool(t, tenant, "echo_ctx", tools.PermRead, func(ctx context.Context, args string) (string, error) {
		gotTenant = resource.TenantIDFrom(ctx)
		gotAgent = resource.AgentIDFrom(ctx)
		gotWS = resource.WorkspaceFrom(ctx)
		gotBus, _ = resource.BusFrom(ctx)
		var p struct {
			Msg string `json:"msg"`
		}
		_ = json.Unmarshal([]byte(args), &p)
		return "echo:" + p.Msg, nil
	})

	turn := 0
	var turn2Inputs []ai.Input
	model := registerTestModel(t, func(_ context.Context, _ string, _ ai.Options, inputs []ai.Input) (ai.Streamer, error) {
		turn++
		if turn == 1 {
			return &sliceStreamer{
				res: ai.Result{
					Outputs: []ai.Input{
						ai.ToolCall{CallID: "call-1", Name: "echo_ctx", Arguments: `{"msg":"ping"}`},
					},
				},
			}, nil
		}
		turn2Inputs = append([]ai.Input(nil), inputs...)
		return &sliceStreamer{
			events: []ai.Event{{Kind: ai.EventText, Delta: "final answer"}},
			res:    ai.Result{Text: "final answer"},
		}, nil
	})

	l, err := New(b, Options{
		TenantID:  tenant,
		AgentID:   "ag-tool",
		Adapter:   testAdapterID,
		Model:     model,
		Workspace: ws,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer l.Close()

	var events []Event
	if err := l.Run(context.Background(), "run tool", func(ev Event) {
		events = append(events, ev)
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if gotTenant != tenant || gotAgent != "ag-tool" || gotWS != ws || gotBus != b {
		t.Errorf("tool resource ctx = (tenant=%q agent=%q ws=%q busMatch=%v), want (%q, %q, %q, true)",
			gotTenant, gotAgent, gotWS, gotBus == b, tenant, "ag-tool", ws)
	}

	var sawCall, sawResult, sawDone bool
	for _, ev := range events {
		switch ev.Type {
		case KindToolCall:
			sawCall = ev.CallID == "call-1" && ev.Name == "echo_ctx"
		case KindToolResult:
			sawResult = ev.CallID == "call-1" && ev.Output == "echo:ping"
		case KindDone:
			sawDone = ev.Turn == 2 && ev.Output == "final answer"
		}
	}
	if !sawCall || !sawResult || !sawDone {
		t.Fatalf("missing expected events (call=%v result=%v done=%v): %+v", sawCall, sawResult, sawDone, events)
	}

	foundToolResult := false
	for _, in := range turn2Inputs {
		if tr, ok := in.(ai.ToolResult); ok && tr.CallID == "call-1" && tr.Output == "echo:ping" {
			foundToolResult = true
		}
	}
	if !foundToolResult {
		t.Errorf("turn 2 inputs missing ToolResult echo:ping: %#v", turn2Inputs)
	}
}

func TestLoopAsyncToolCompletionFoldsIntoNextTurn(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tenant := uniqueTenant(t)
	releaseTool := make(chan struct{})
	completedObserved := make(chan struct{}, 1)

	registerTenantTool(t, tenant, "bg_work", tools.PermRead, func(context.Context, string) (string, error) {
		<-releaseTool
		return "async-payload-42", nil
	})

	turn := 0
	var turn3Inputs []ai.Input
	model := registerTestModel(t, func(_ context.Context, _ string, _ ai.Options, inputs []ai.Input) (ai.Streamer, error) {
		turn++
		switch turn {
		case 1:
			return &sliceStreamer{
				res: ai.Result{
					Outputs: []ai.Input{
						ai.ToolCall{CallID: "call-async", Name: "bg_work", Arguments: `{"async":true}`},
					},
				},
			}, nil
		case 2:
			// Release async tool and wait for tools.completed to be delivered
			// to the track before closing turn 2 with a tool-free assistant message.
			close(releaseTool)
			select {
			case <-completedObserved:
			case <-time.After(2 * time.Second):
				return nil, errors.New("timed out waiting for async tool completion")
			}
			return &sliceStreamer{
				res: ai.Result{Text: "waiting on background job"},
			}, nil
		default:
			turn3Inputs = append([]ai.Input(nil), inputs...)
			return &sliceStreamer{
				events: []ai.Event{{Kind: ai.EventText, Delta: "received async-payload-42"}},
				res:    ai.Result{Text: "received async-payload-42"},
			}, nil
		}
	})

	l, err := New(b, Options{
		TenantID: tenant,
		Adapter:  testAdapterID,
		Model:    model,
		MaxTurns: 5,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer l.Close()

	// Subscribe after New so the track's onToolCompleted handler runs first on
	// the agent's serial bus queue before completedObserved fires.
	unsubDone, err := bus.Subscribe(context.Background(), b, string(tools.EventCompleted), func(_ context.Context, _ bus.Event[tools.Completed]) error {
		select {
		case completedObserved <- struct{}{}:
		default:
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe completed: %v", err)
	}
	defer unsubDone()

	var doneEvent Event
	if err := l.Run(context.Background(), "start bg", func(ev Event) {
		if ev.Type == KindDone {
			doneEvent = ev
		}
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}

	if turn != 3 {
		t.Fatalf("turns = %d, want 3 (async notification should trigger turn 3)", turn)
	}
	if doneEvent.Type != KindDone || doneEvent.Output != "received async-payload-42" {
		t.Errorf("doneEvent = %+v", doneEvent)
	}

	foundNotif := false
	for _, in := range turn3Inputs {
		if m, ok := in.(ai.Message); ok && m.Role == ai.RoleNotification && strings.Contains(m.Content, "async-payload-42") {
			foundNotif = true
		}
	}
	if !foundNotif {
		t.Errorf("turn 3 inputs missing async notification payload: %#v", turn3Inputs)
	}
}

func TestLoopApprovalGateApproveAndDeny(t *testing.T) {
	runCase := func(t *testing.T, approve bool) {
		b := bus.New()
		defer b.Close()

		tenant := uniqueTenant(t)
		var executed atomic.Bool
		registerTenantTool(t, tenant, "danger_exec", tools.PermExec, func(context.Context, string) (string, error) {
			executed.Store(true)
			return "ran-ok", nil
		})

		turn := 0
		model := registerTestModel(t, func(context.Context, string, ai.Options, []ai.Input) (ai.Streamer, error) {
			turn++
			if turn == 1 {
				return &sliceStreamer{
					res: ai.Result{
						Outputs: []ai.Input{
							ai.ToolCall{CallID: "call-gate", Name: "danger_exec", Arguments: `{}`},
						},
					},
				}, nil
			}
			return &sliceStreamer{res: ai.Result{Text: "done"}}, nil
		})

		l, err := New(b, Options{
			TenantID: tenant,
			Adapter:  testAdapterID,
			Model:    model,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer l.Close()

		if err := l.Executor().SetApprovalMode(tools.ApprovalAsk); err != nil {
			t.Fatalf("SetApprovalMode: %v", err)
		}

		reqCh := make(chan Event, 1)
		var resolved Event
		var toolRes Event
		errCh := make(chan error, 1)
		go func() {
			errCh <- l.Run(context.Background(), "run dangerous", func(ev Event) {
				switch ev.Type {
				case KindApprovalRequired:
					reqCh <- ev
				case KindApprovalResolved:
					resolved = ev
				case KindToolResult:
					toolRes = ev
				}
			})
		}()

		select {
		case req := <-reqCh:
			if req.CallID != "call-gate" || req.Permission != tools.PermExec {
				t.Fatalf("approval request = %+v", req)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for KindApprovalRequired")
		}

		if _, err := l.Executor().ResolveApproval("call-gate", tools.ApprovalDecision{Approved: approve}); err != nil {
			t.Fatalf("ResolveApproval: %v", err)
		}

		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("Run: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Run did not finish after ResolveApproval")
		}

		if resolved.Approved == nil || *resolved.Approved != approve {
			t.Errorf("resolved event = %+v, want Approved=%v", resolved, approve)
		}
		if executed.Load() != approve {
			t.Errorf("tool executed = %v, want %v", executed.Load(), approve)
		}
		if approve && toolRes.Output != "ran-ok" {
			t.Errorf("approved toolRes.Output = %q, want ran-ok", toolRes.Output)
		}
		if !approve && !strings.Contains(toolRes.Output, "error:") {
			t.Errorf("denied toolRes.Output = %q, want error output", toolRes.Output)
		}
	}

	t.Run("approve", func(t *testing.T) { runCase(t, true) })
	t.Run("deny", func(t *testing.T) { runCase(t, false) })
}
