package worker

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"anyagent/pkg/ai"
	_ "anyagent/pkg/ai/adapter/openai"
	"anyagent/pkg/ai/aitest"
	"anyagent/pkg/bus"
	_ "anyagent/pkg/tools/meta"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func TestProjectHistoryAndLastMessagePreview(t *testing.T) {
	inputs := []ai.Input{
		ai.Message{Role: ai.RoleUser, Content: "inspect file"},
		ai.Reasoning{Summary: "plan first"},
		ai.Reasoning{Content: "check disk"},
		ai.Reasoning{}, // empty reasoning is skipped
		ai.ToolCall{CallID: "c1", Name: "read", Arguments: `{"path":"a.txt"}`},
		ai.ToolResult{CallID: "c1", Output: "file body"},
		ai.ToolResult{CallID: "orphan", Output: "unmatched output"},
		ai.Message{Role: ai.RoleAssistant, Content: "part one"},
		ai.Message{Role: ai.RoleAssistant, Content: "part two"},
		ai.Message{Role: ai.RoleNotification, Content: "async done"},
	}

	got := projectHistory(inputs)
	if len(got) != 3 {
		t.Fatalf("len(projectHistory) = %d, want 3 (%+v)", len(got), got)
	}
	if got[0].Role != webproto.RoleUser || got[0].Text != "inspect file" {
		t.Fatalf("msg[0] = %+v", got[0])
	}
	asst := got[1]
	if asst.Role != webproto.RoleAssistant {
		t.Fatalf("msg[1].Role = %q, want assistant", asst.Role)
	}
	if asst.Reasoning != "plan first\ncheck disk" {
		t.Fatalf("msg[1].Reasoning = %q", asst.Reasoning)
	}
	if asst.Text != "part one\n\npart two" {
		t.Fatalf("msg[1].Text = %q", asst.Text)
	}
	if len(asst.Tools) != 2 {
		t.Fatalf("len(msg[1].Tools) = %d, want 2 (%+v)", len(asst.Tools), asst.Tools)
	}
	if asst.Tools[0].CallID != "c1" || !asst.Tools[0].HasOutput || asst.Tools[0].Output != "file body" {
		t.Fatalf("tool[0] = %+v", asst.Tools[0])
	}
	if asst.Tools[1].CallID != "orphan" || asst.Tools[1].Name != "tool" || !asst.Tools[1].HasOutput {
		t.Fatalf("tool[1] = %+v", asst.Tools[1])
	}
	if got[2].Role != webproto.RoleNotification || got[2].Text != "async done" {
		t.Fatalf("msg[2] = %+v", got[2])
	}

	if preview := lastMessagePreview(got); preview != "async done" {
		t.Fatalf("lastMessagePreview = %q, want %q", preview, "async done")
	}
	toolOnly := []webproto.HistoryMessage{{
		Role:  webproto.RoleAssistant,
		Text:  "   ",
		Tools: []webproto.HistoryToolCall{{Name: "read"}, {Name: "grep"}},
	}}
	if preview := lastMessagePreview(toolOnly); preview != "Used grep" {
		t.Fatalf("lastMessagePreview(toolOnly) = %q, want %q", preview, "Used grep")
	}
	if preview := lastMessagePreview(nil); preview != "" {
		t.Fatalf("lastMessagePreview(nil) = %q, want empty", preview)
	}
}

func TestSessionHistoryEndToEnd(t *testing.T) {
	ws := t.TempDir()
	notePath := filepath.Join(ws, "note.txt")
	if err := os.WriteFile(notePath, []byte("history content"), 0o644); err != nil {
		t.Fatal(err)
	}

	provider := aitest.NewSequenceServer(t,
		aitest.ToolCallTurn("reading note", "call_hist", "read", map[string]any{"path": notePath}),
		aitest.TextTurn("done reading"),
	)

	b := bus.New()
	defer b.Close()
	attachTenantT(t, "t-hist", b, WithWorkspaceRoot(ws))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	created, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, b, rpc.EventSessionCreate, webproto.SessionCreateRequest{
		Adapter: "openai", Model: "m", APIKey: "k", BaseURL: provider.URL,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	frames := make(chan webproto.RunFrame, 32)
	runID := bus.NewCorrelationID()
	unsub, err := bus.Subscribe[webproto.RunFrame](ctx, b, string(rpc.EventRunFrame), func(_ context.Context, e bus.Event[webproto.RunFrame]) error {
		if e.CorrelationID == runID {
			frames <- e.Payload
		}
		return nil
	})
	if err != nil {
		t.Fatalf("subscribe frames: %v", err)
	}
	defer unsub()

	if _, err := rpc.CallWithCorrelation[webproto.RunStartRequest, webproto.RunStartReply](ctx, b, runID, rpc.EventRunStart, webproto.RunStartRequest{
		ID:    created.ID,
		Input: "show note",
	}); err != nil {
		t.Fatalf("run start: %v", err)
	}

	for {
		select {
		case f := <-frames:
			if f.EOF {
				goto finished
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for run EOF")
		}
	}
finished:

	hist, err := rpc.Call[webproto.SessionHistoryRequest, webproto.SessionHistoryReply](ctx, b, rpc.EventSessionHistory, webproto.SessionHistoryRequest{
		ID: created.ID,
	})
	if err != nil {
		t.Fatalf("history: %v", err)
	}
	if hist.CreatedAt.IsZero() || hist.Running {
		t.Fatalf("unexpected history header: %+v", hist)
	}
	if len(hist.Messages) != 2 {
		t.Fatalf("len(hist.Messages) = %d, want 2 (%+v)", len(hist.Messages), hist.Messages)
	}
	if hist.Messages[0].Role != webproto.RoleUser || hist.Messages[0].Text != "show note" {
		t.Fatalf("user msg = %+v", hist.Messages[0])
	}
	asst := hist.Messages[1]
	if asst.Role != webproto.RoleAssistant || asst.Text != "done reading" || asst.Reasoning != "reading note" {
		t.Fatalf("assistant msg = %+v", asst)
	}
	if len(asst.Tools) != 1 || asst.Tools[0].CallID != "call_hist" || !asst.Tools[0].HasOutput {
		t.Fatalf("assistant tools = %+v", asst.Tools)
	}

	list, err := rpc.Call[webproto.SessionListRequest, []webproto.SessionSummary](ctx, b, rpc.EventSessionList, webproto.SessionListRequest{})
	if err != nil || len(list) != 1 || list[0].LastMessage != "done reading" {
		t.Fatalf("session list = (%+v, %v), want LastMessage='done reading'", list, err)
	}
}
