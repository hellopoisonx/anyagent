package worker

import (
	"context"
	"errors"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "anyagent/pkg/ai/adapter/openai"
	"anyagent/pkg/ai/aitest"
	"anyagent/pkg/bus"
	ctxevent "anyagent/pkg/ctxmgr/event"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func TestWorkerRoutineCreateDeleteRaceNoGoroutineLeak(t *testing.T) {
	hasRoutineTicker := func() bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		return strings.Contains(string(buf[:n]), "runRoutineTicker")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for range 15 {
		b := bus.New()
		svc, err := AttachTenant("t-race", b)
		if err != nil {
			_ = b.Close()
			t.Fatalf("AttachTenant: %v", err)
		}
		created, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, b, rpc.EventSessionCreate, webproto.SessionCreateRequest{
			Adapter: "openai", Model: "m", APIKey: "k",
		})
		if err != nil {
			_ = svc.Close()
			_ = b.Close()
			t.Fatalf("create: %v", err)
		}

		raceCtx, raceCancel := context.WithTimeout(ctx, 100*time.Millisecond)
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			_, _ = rpc.Call[webproto.RoutineCreateRequest, webproto.Routine](raceCtx, b, rpc.EventRoutineCreate, webproto.RoutineCreateRequest{
				ID:          created.ID,
				Title:       "ping",
				Prompt:      "ping",
				IntervalSec: 1,
			})
		}()
		go func() {
			defer wg.Done()
			_, _ = rpc.Call[webproto.SessionDeleteRequest, webproto.SessionDeleteReply](raceCtx, b, rpc.EventSessionDelete, webproto.SessionDeleteRequest{
				ID: created.ID,
			})
		}()
		go func() {
			defer wg.Done()
			_ = svc.Close()
		}()
		wg.Wait()
		raceCancel()
		_ = svc.Close()
		_ = b.Close()
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !hasRoutineTicker() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	if hasRoutineTicker() {
		t.Fatal("leaked runRoutineTicker goroutine still running after delete/close")
	}
}

func TestWorkerRoutineLifecycleBusyConflictAndTickerTrace(t *testing.T) {
	// Gate the first provider request so an active run genuinely occupies the session slot.
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})
	var reqCount atomic.Int32
	provider := aitest.NewDynamicServer(t, func([]byte) string {
		if reqCount.Add(1) == 1 {
			close(firstEntered)
			<-releaseFirst
			return aitest.TextTurn("gated ok")
		}
		return aitest.TextTurn("routine ok")
	})

	b := bus.New()
	defer b.Close()
	attachTenantT(t, "t-routine", b)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	created, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, b, rpc.EventSessionCreate, webproto.SessionCreateRequest{
		Adapter: "openai", Model: "m", APIKey: "k", BaseURL: provider.URL,
	})
	if err != nil {
		t.Fatalf("create session: %v", err)
	}

	// Validation errors.
	_, err = rpc.Call[webproto.RoutineCreateRequest, webproto.Routine](ctx, b, rpc.EventRoutineCreate, webproto.RoutineCreateRequest{
		ID: created.ID, Title: "", Prompt: "x",
	})
	var se *rpc.StatusError
	if !errors.As(err, &se) || se.Status != http.StatusBadRequest {
		t.Fatalf("empty title err = %#v, want 400", err)
	}
	_, err = rpc.Call[webproto.RoutineCreateRequest, webproto.Routine](ctx, b, rpc.EventRoutineCreate, webproto.RoutineCreateRequest{
		ID: created.ID, Title: "bad", Prompt: "x", IntervalSec: -1,
	})
	se = nil
	if !errors.As(err, &se) || se.Status != http.StatusBadRequest {
		t.Fatalf("negative interval err = %#v, want 400", err)
	}

	rtn, err := rpc.Call[webproto.RoutineCreateRequest, webproto.Routine](ctx, b, rpc.EventRoutineCreate, webproto.RoutineCreateRequest{
		ID:     created.ID,
		Title:  "manual",
		Prompt: "ping manual",
	})
	if err != nil {
		t.Fatalf("create manual routine: %v", err)
	}

	listed, err := rpc.Call[webproto.RoutineListRequest, []webproto.Routine](ctx, b, rpc.EventRoutineList, webproto.RoutineListRequest{ID: created.ID})
	if err != nil || len(listed) != 1 || listed[0].ID != rtn.ID {
		t.Fatalf("routine list = (%+v, %v)", listed, err)
	}

	// Start a real run gated on the fake provider, then verify concurrent routine run fails 409.
	gatedFrames := make(chan webproto.RunFrame, 16)
	gatedRunID := bus.NewCorrelationID()
	unsubGated, err := bus.Subscribe[webproto.RunFrame](ctx, b, string(rpc.EventRunFrame), func(_ context.Context, e bus.Event[webproto.RunFrame]) error {
		if e.CorrelationID == gatedRunID {
			gatedFrames <- e.Payload
		}
		return nil
	})
	if err != nil {
		t.Fatalf("subscribe gated frames: %v", err)
	}
	defer unsubGated()

	if _, err := rpc.CallWithCorrelation[webproto.RunStartRequest, webproto.RunStartReply](ctx, b, gatedRunID, rpc.EventRunStart, webproto.RunStartRequest{
		ID:    created.ID,
		Input: "hold slot",
	}); err != nil {
		t.Fatalf("gated run start: %v", err)
	}
	select {
	case <-firstEntered:
	case <-ctx.Done():
		t.Fatal("timed out waiting for gated provider request")
	}

	_, err = rpc.Call[webproto.RoutineRunRequest, webproto.RunStartReply](ctx, b, rpc.EventRoutineRun, webproto.RoutineRunRequest{
		ID:        created.ID,
		RoutineID: rtn.ID,
	})
	se = nil
	if !errors.As(err, &se) || se.Status != http.StatusConflict {
		close(releaseFirst)
		t.Fatalf("busy routine run err = %#v, want 409", err)
	}

	// Release gated turn and wait for its EOF before running the manual routine.
	close(releaseFirst)
	for {
		select {
		case f := <-gatedFrames:
			if f.EOF {
				goto gatedDone
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for gated run EOF")
		}
	}
gatedDone:

	// Manual routine run streams frames and records LastRunAt.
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

	reply, err := rpc.CallWithCorrelation[webproto.RoutineRunRequest, webproto.RunStartReply](ctx, b, runID, rpc.EventRoutineRun, webproto.RoutineRunRequest{
		ID:        created.ID,
		RoutineID: rtn.ID,
	})
	if err != nil || reply.RunID != runID {
		t.Fatalf("routine run reply = %+v, err = %v", reply, err)
	}
	for {
		select {
		case f := <-frames:
			if f.EOF {
				goto manualDone
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for routine run EOF")
		}
	}
manualDone:

	listed, err = rpc.Call[webproto.RoutineListRequest, []webproto.Routine](ctx, b, rpc.EventRoutineList, webproto.RoutineListRequest{ID: created.ID})
	if err != nil || len(listed) != 1 || listed[0].LastRunAt.IsZero() || listed[0].LastError != "" {
		t.Fatalf("routine list after manual run = (%+v, %v), want non-zero LastRunAt", listed, err)
	}

	// Delete routine and verify 404 on repeat delete.
	if _, err := rpc.Call[webproto.RoutineDeleteRequest, struct{}](ctx, b, rpc.EventRoutineDelete, webproto.RoutineDeleteRequest{
		ID:        created.ID,
		RoutineID: rtn.ID,
	}); err != nil {
		t.Fatalf("delete routine: %v", err)
	}
	_, err = rpc.Call[webproto.RoutineDeleteRequest, struct{}](ctx, b, rpc.EventRoutineDelete, webproto.RoutineDeleteRequest{
		ID:        created.ID,
		RoutineID: rtn.ID,
	})
	se = nil
	if !errors.As(err, &se) || se.Status != http.StatusNotFound {
		t.Fatalf("repeat delete routine err = %#v, want 404", err)
	}

	// Scheduled ticker run must propagate one runID CorrelationID across OpUser and OpModel checkpoints.
	userTraceCh := make(chan string, 8)
	modelTraceCh := make(chan string, 8)
	unsubCkpt, err := bus.Subscribe[ctxevent.ContextCheckpointed](ctx, b, ctxevent.EventContextCheckpointed, func(_ context.Context, e bus.Event[ctxevent.ContextCheckpointed]) error {
		switch e.Payload.OpType {
		case ctxevent.OpUser:
			select {
			case userTraceCh <- e.CorrelationID:
			default:
			}
		case ctxevent.OpModel:
			select {
			case modelTraceCh <- e.CorrelationID:
			default:
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("subscribe checkpoints: %v", err)
	}
	defer unsubCkpt()

	if _, err := rpc.Call[webproto.RoutineCreateRequest, webproto.Routine](ctx, b, rpc.EventRoutineCreate, webproto.RoutineCreateRequest{
		ID:          created.ID,
		Title:       "scheduled",
		Prompt:      "ping scheduled",
		IntervalSec: 1,
	}); err != nil {
		t.Fatalf("create scheduled routine: %v", err)
	}

	var userTrace, modelTrace string
	select {
	case userTrace = <-userTraceCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for scheduled routine OpUser checkpoint")
	}
	select {
	case modelTrace = <-modelTraceCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for scheduled routine OpModel checkpoint")
	}
	if userTrace == "" || userTrace != modelTrace {
		t.Fatalf("scheduled routine trace mismatch: OpUser=%q OpModel=%q", userTrace, modelTrace)
	}
}
