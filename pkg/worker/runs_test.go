package worker

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"anyagent/pkg/ai/aitest"
	"anyagent/pkg/bus"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func TestStartStreamedRunReplyFailureClearsRunningState(t *testing.T) {
	provider := aitest.NewStaticServer(t, "after recovery")

	b := bus.New()
	defer b.Close()
	svc := attachTenantT(t, "t-reply-fail", b)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	created, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, b, rpc.EventSessionCreate, webproto.SessionCreateRequest{
		Adapter: "openai", Model: "m", APIKey: "k", BaseURL: provider.URL,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	sess, ok := svc.sessionByID(created.ID)
	if !ok {
		t.Fatalf("session %q missing", created.ID)
	}

	// Stall QueueWebReply and fill its buffer so ReplyOK fails deterministically with context.Canceled.
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	unsubBlock, err := bus.Subscribe[struct{}](ctx, b, "test.block_reply", func(_ context.Context, _ bus.Event[struct{}]) error {
		enteredOnce.Do(func() { close(entered) })
		<-release
		return nil
	})
	if err != nil {
		t.Fatalf("subscribe blocker: %v", err)
	}

	if _, err := bus.Publish(ctx, b, "test.block_reply", rpc.QueueWebReply, struct{}{}); err != nil {
		t.Fatalf("publish blocker: %v", err)
	}
	<-entered

	fillCtx, fillCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	for {
		if _, err := bus.Publish(fillCtx, b, "test.fill_reply", rpc.QueueWebReply, struct{}{}); err != nil {
			break
		}
	}
	fillCancel()

	failedCtx, failedCancel := context.WithCancel(ctx)
	failedCancel()
	if err := svc.startStreamedRun(failedCtx, sess, runLaunch{
		runID: bus.NewCorrelationID(),
		input: "dropped",
	}); !errors.Is(err, context.Canceled) {
		close(release)
		unsubBlock()
		t.Fatalf("startStreamedRun with full reply queue err = %v, want context.Canceled", err)
	}

	// Running state and slot must both have been cleared on ReplyOK failure.
	if sess.isRunning() {
		close(release)
		unsubBlock()
		t.Fatal("sess.isRunning() remained true after startStreamedRun ReplyOK failure")
	}

	close(release)
	unsubBlock()

	// Follow-up run must succeed cleanly end-to-end.
	frames := make(chan webproto.RunFrame, 16)
	runID := bus.NewCorrelationID()
	unsubFrames, err := bus.Subscribe[webproto.RunFrame](ctx, b, string(rpc.EventRunFrame), func(_ context.Context, e bus.Event[webproto.RunFrame]) error {
		if e.CorrelationID == runID {
			frames <- e.Payload
		}
		return nil
	})
	if err != nil {
		t.Fatalf("subscribe frames: %v", err)
	}
	defer unsubFrames()

	if _, err := rpc.CallWithCorrelation[webproto.RunStartRequest, webproto.RunStartReply](ctx, b, runID, rpc.EventRunStart, webproto.RunStartRequest{
		ID:    created.ID,
		Input: "hello again",
	}); err != nil {
		t.Fatalf("follow-up run start err = %v", err)
	}

	var sawDone bool
	for {
		select {
		case f := <-frames:
			if f.Event != nil && f.Event.Type == webproto.KindDone && f.Event.Output == "after recovery" {
				sawDone = true
			}
			if f.EOF {
				if !sawDone {
					t.Fatal("EOF before done event on follow-up run")
				}
				return
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for follow-up run")
		}
	}
}

func TestSessionCRUDCapabilitiesAndApprovals(t *testing.T) {
	ws := t.TempDir()
	sampleFile := filepath.Join(ws, "hello.txt")
	if err := os.WriteFile(sampleFile, []byte("hello world"), 0o644); err != nil {
		t.Fatal(err)
	}
	provider := aitest.NewSequenceServer(t,
		aitest.ToolCallTurn("check file", "call_1", "read", map[string]any{"path": sampleFile}),
		aitest.TextTurn("read complete"),
	)

	b := bus.New()
	defer b.Close()
	attachTenantT(t, "t-crud", b, WithWorkspaceRoot(ws))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Capabilities returns registered tools (via RegisteredForTenant), resources, and adapters.
	caps, err := rpc.Call[webproto.CapabilitiesRequest, webproto.CapabilitiesReply](ctx, b, rpc.EventCapabilities, webproto.CapabilitiesRequest{})
	if err != nil {
		t.Fatalf("capabilities: %v", err)
	}
	if len(caps.Tools) == 0 || len(caps.Adapters) == 0 {
		t.Fatalf("unexpected empty capabilities: %+v", caps)
	}

	created, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, b, rpc.EventSessionCreate, webproto.SessionCreateRequest{
		Adapter: "openai", Model: "m", APIKey: "k", BaseURL: provider.URL,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	// Patch approval mode to ask.
	askMode := webproto.ApprovalAsk
	patched, err := rpc.Call[webproto.SessionPatchRequest, webproto.SessionPatchReply](ctx, b, rpc.EventSessionPatch, webproto.SessionPatchRequest{
		ID:           created.ID,
		ApprovalMode: &askMode,
	})
	if err != nil || patched.ApprovalMode != webproto.ApprovalAsk {
		t.Fatalf("patch = (%+v, %v), want ask", patched, err)
	}

	// Run triggers approval_required for read tool; list and approve it over bus.
	frames := make(chan webproto.RunFrame, 32)
	runID := bus.NewCorrelationID()
	unsubFrames, err := bus.Subscribe[webproto.RunFrame](ctx, b, string(rpc.EventRunFrame), func(_ context.Context, e bus.Event[webproto.RunFrame]) error {
		if e.CorrelationID == runID {
			frames <- e.Payload
		}
		return nil
	})
	if err != nil {
		t.Fatalf("subscribe frames: %v", err)
	}
	defer unsubFrames()

	if _, err := rpc.CallWithCorrelation[webproto.RunStartRequest, webproto.RunStartReply](ctx, b, runID, rpc.EventRunStart, webproto.RunStartRequest{
		ID:    created.ID,
		Input: "read hello.txt",
	}); err != nil {
		t.Fatalf("run start: %v", err)
	}

	var sawApproval, sawDone bool
	for {
		select {
		case f := <-frames:
			if f.Event != nil && f.Event.Type == webproto.KindApprovalRequired {
				sawApproval = true
				pending, err := rpc.Call[webproto.ApprovalListRequest, []webproto.ApprovalRequest](ctx, b, rpc.EventApprovalList, webproto.ApprovalListRequest{ID: created.ID})
				if err != nil || len(pending) != 1 || pending[0].CallID != "call_1" {
					t.Fatalf("approval list = (%+v, %v)", pending, err)
				}
				approved := true
				res, err := rpc.Call[webproto.ApprovalResolveRequest, webproto.ApprovalResolution](ctx, b, rpc.EventApprovalResolve, webproto.ApprovalResolveRequest{
					ID:       created.ID,
					CallID:   "call_1",
					Approved: &approved,
					Remember: true,
				})
				if err != nil || !res.Approved || res.CallID != "call_1" {
					t.Fatalf("approval resolve = (%+v, %v)", res, err)
				}
			}
			if f.Event != nil && f.Event.Type == webproto.KindDone && f.Event.Output == "read complete" {
				sawDone = true
			}
			if f.EOF {
				goto doneRun
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for approval run")
		}
	}
doneRun:
	if !sawApproval || !sawDone {
		t.Fatalf("sawApproval=%v sawDone=%v, want both true", sawApproval, sawDone)
	}

	detail, err := rpc.Call[webproto.SessionGetRequest, webproto.SessionDetail](ctx, b, rpc.EventSessionGet, webproto.SessionGetRequest{ID: created.ID})
	if err != nil || !detail.RememberedTools["read"] {
		t.Fatalf("session get = (%+v, %v), want remembered read", detail, err)
	}

	del, err := rpc.Call[webproto.SessionDeleteRequest, webproto.SessionDeleteReply](ctx, b, rpc.EventSessionDelete, webproto.SessionDeleteRequest{ID: created.ID})
	if err != nil || del.Remaining != 0 {
		t.Fatalf("session delete = (%+v, %v), want remaining 0", del, err)
	}
}
