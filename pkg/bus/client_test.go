package bus

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"

	"anyagent/pkg/bus/buspb"
	"anyagent/pkg/bus/buspb/buspbconnect"
)

// scriptedBusHandler lets tests deterministically control Stream ACKs to verify
// clientTransport rollback and cleanup on ACK timeout / stream errors.
type scriptedBusHandler struct {
	buspbconnect.UnimplementedBusServiceHandler
	ackAddCalls atomic.Int32
	allowAdds   int32
	holdOnEOF   chan struct{}
}

func (h *scriptedBusHandler) Stream(ctx context.Context, stream *connect.BidiStream[buspb.StreamRequest, buspb.StreamResponse]) error {
	for {
		req, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			if h.holdOnEOF != nil {
				select {
				case <-h.holdOnEOF:
				case <-ctx.Done():
				}
			}
			return nil
		}
		if err != nil {
			return err
		}
		switch req.GetAction() {
		case buspb.SubAction_SUB_ACTION_UNSPECIFIED:
			if err := stream.Send(&buspb.StreamResponse{
				Frame: &buspb.StreamResponse_AckReqId{AckReqId: req.GetReqId()},
			}); err != nil {
				return err
			}
		case buspb.SubAction_SUB_ACTION_ADD:
			if h.ackAddCalls.Add(1) <= h.allowAdds {
				if err := stream.Send(&buspb.StreamResponse{
					Frame: &buspb.StreamResponse_AckReqId{AckReqId: req.GetReqId()},
				}); err != nil {
					return err
				}
			}
			// Otherwise intentionally withhold ACK until client times out or disconnects.
		case buspb.SubAction_SUB_ACTION_REMOVE:
		}
	}
}

func startScriptedGRPCBus(t *testing.T, handler buspbconnect.BusServiceHandler) string {
	t.Helper()
	ln, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	mux := http.NewServeMux()
	path, h := buspbconnect.NewBusServiceHandler(handler)
	mux.Handle(path, h)
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	srv := &http.Server{Handler: mux, Protocols: &p}
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve: %v", err)
		}
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return ln.Addr().String()
}

func TestGRPC_ClientSubscribeFailureCleansUpLocalSubAndPatRefs(t *testing.T) {
	t.Run("handshake_rejected_cleans_local_sub_and_fails_call_fast", func(t *testing.T) {
		mgr := NewManager()
		defer mgr.Close()
		target := startTestGRPCBus(t, "127.0.0.1:0", mgr, WithPinnedTenant("allowed"))

		disconnected := make(chan error, 1)
		remoteMgr, err := DialRemoteManager(context.Background(), target,
			WithControlTimeout(500*time.Millisecond),
			WithDisconnectHook(func(err error) { disconnected <- err }),
		)
		if err != nil {
			t.Fatalf("DialRemoteManager: %v", err)
		}
		defer remoteMgr.Close()

		deniedBus := remoteMgr.Bus("denied")
		unsub, firstErr := Subscribe[textPayload](context.Background(), deniedBus, "agent.*", func(_ context.Context, _ Event[textPayload]) error {
			return nil
		})
		if !errors.Is(firstErr, ErrPermissionDenied) {
			t.Fatalf("Subscribe on denied remote bus = %v, want ErrPermissionDenied", firstErr)
		}

		ct := deniedBus.t.(*clientTransport)
		ct.subs.mu.RLock()
		subCount := len(ct.subs.subs)
		ct.subs.mu.RUnlock()
		if subCount != 0 {
			t.Fatalf("phantom local subs remaining = %d, want 0", subCount)
		}
		ct.mu.Lock()
		patCount := len(ct.patRefs)
		ct.mu.Unlock()
		if patCount != 0 {
			t.Fatalf("leaked patRefs = %d, want 0", patCount)
		}
		ct.ackMu.Lock()
		ackCount := len(ct.pendingAcks)
		ct.ackMu.Unlock()
		if ackCount != 0 {
			t.Fatalf("leaked pendingAcks = %d, want 0", ackCount)
		}
		unsub() // idempotent no-op

		select {
		case dErr := <-disconnected:
			if connect.CodeOf(dErr) != connect.CodePermissionDenied {
				t.Errorf("disconnect err = %v (code=%v), want PermissionDenied", dErr, connect.CodeOf(dErr))
			}
		case <-time.After(2 * time.Second):
			t.Fatal("expected disconnect hook on rejected subscribe stream")
		}

		// Subscribe must fail fast on broken remote subscribe instead of hanging.
		start := time.Now()
		_, subErr := Subscribe[textPayload](context.Background(), deniedBus, "web.reply", func(_ context.Context, _ Event[textPayload]) error {
			return nil
		})
		if !errors.Is(subErr, ErrPermissionDenied) || connect.CodeOf(subErr) != connect.CodePermissionDenied {
			t.Fatalf("Subscribe on denied remote bus = %v, want PermissionDenied", subErr)
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("Subscribe took %s, expected fast failure", elapsed)
		}
	})

	t.Run("ack_timeout_rolls_back_patRefs_and_preserves_existing_refcount", func(t *testing.T) {
		handler := &scriptedBusHandler{allowAdds: 1}
		target := startScriptedGRPCBus(t, handler)

		disconnected := make(chan error, 2)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		b, err := DialTenant(ctx, target, "t-ack",
			WithControlTimeout(80*time.Millisecond),
			WithDisconnectHook(func(err error) { disconnected <- err }),
		)
		if err != nil {
			t.Fatalf("DialTenant: %v", err)
		}
		defer b.Close()

		// First subscribe succeeds: patRefs["shared.*"] == 1, subs == 1.
		unsub1, err := Subscribe[textPayload](ctx, b, "shared.*", func(_ context.Context, _ Event[textPayload]) error {
			return nil
		})
		if err != nil {
			t.Fatalf("Subscribe 1: %v", err)
		}
		ct := b.t.(*clientTransport)
		ct.mu.Lock()
		if ct.patRefs["shared.*"] != 1 {
			ct.mu.Unlock()
			t.Fatalf("patRefs after sub1 = %d, want 1", ct.patRefs["shared.*"])
		}
		ct.mu.Unlock()

		// Second subscribe on same pattern times out waiting for ACK -> must roll back to 1, not leave 2.
		unsub2, sub2Err := Subscribe[textPayload](ctx, b, "shared.*", func(_ context.Context, _ Event[textPayload]) error {
			return nil
		})
		if !errors.Is(sub2Err, context.DeadlineExceeded) {
			t.Fatalf("Subscribe 2 err = %v, want DeadlineExceeded", sub2Err)
		}
		ct.subs.mu.RLock()
		subCount := len(ct.subs.subs)
		ct.subs.mu.RUnlock()
		if subCount != 1 {
			t.Fatalf("local subs after failed sub2 = %d, want 1", subCount)
		}
		ct.mu.Lock()
		refAfterFail := ct.patRefs["shared.*"]
		ct.mu.Unlock()
		if refAfterFail != 1 {
			t.Fatalf("patRefs after failed sub2 = %d, want 1", refAfterFail)
		}

		// Calling returned no-op unsub2 must not decrement sub1's refcount.
		unsub2()
		ct.mu.Lock()
		refAfterNoop := ct.patRefs["shared.*"]
		ct.mu.Unlock()
		if refAfterNoop != 1 {
			t.Fatalf("patRefs after unsub2 no-op = %d, want 1", refAfterNoop)
		}

		select {
		case dErr := <-disconnected:
			if !errors.Is(dErr, context.DeadlineExceeded) {
				t.Errorf("disconnect err = %v, want DeadlineExceeded", dErr)
			}
		case <-time.After(time.Second):
			t.Fatal("expected disconnect hook on subscribe ACK timeout")
		}

		unsub1()
		ct.mu.Lock()
		_, stillPresent := ct.patRefs["shared.*"]
		ct.mu.Unlock()
		if stillPresent {
			t.Fatal("patRefs still contains shared.* after unsub1")
		}
	})

	t.Run("send_error_rolls_back_patRefs_and_local_sub", func(t *testing.T) {
		hold := make(chan struct{})
		defer close(hold)
		handler := &scriptedBusHandler{allowAdds: 1, holdOnEOF: hold}
		target := startScriptedGRPCBus(t, handler)

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		b, err := DialTenant(ctx, target, "t-senderr", WithControlTimeout(500*time.Millisecond))
		if err != nil {
			t.Fatalf("DialTenant: %v", err)
		}
		defer b.Close()

		unsub1, err := Subscribe[textPayload](ctx, b, "shared.*", func(_ context.Context, _ Event[textPayload]) error {
			return nil
		})
		if err != nil {
			t.Fatalf("Subscribe 1: %v", err)
		}
		defer unsub1()

		// Close client request half while server holds the response side open so
		// c.stream stays non-nil and the next st.Send deterministically fails.
		ct := b.t.(*clientTransport)
		ct.mu.Lock()
		_ = ct.stream.CloseRequest()
		ct.mu.Unlock()

		unsub2, err2 := Subscribe[textPayload](ctx, b, "shared.*", func(_ context.Context, _ Event[textPayload]) error {
			return nil
		})
		if err2 == nil {
			t.Fatal("expected send error on Subscribe 2")
		}
		unsub3, err3 := Subscribe[textPayload](ctx, b, "brand.new", func(_ context.Context, _ Event[textPayload]) error {
			return nil
		})
		if err3 == nil {
			t.Fatal("expected send error on Subscribe 3")
		}
		unsub2()
		unsub3()

		ct.subs.mu.RLock()
		subCount := len(ct.subs.subs)
		ct.subs.mu.RUnlock()
		if subCount != 1 {
			t.Fatalf("local subs after send errors = %d, want 1", subCount)
		}
		ct.mu.Lock()
		sharedRef := ct.patRefs["shared.*"]
		_, hasBrandNew := ct.patRefs["brand.new"]
		ct.mu.Unlock()
		if sharedRef != 1 || hasBrandNew {
			t.Fatalf("patRefs after send errors: shared=%d brand.new=%v, want 1/false", sharedRef, hasBrandNew)
		}
	})
}

func TestDialRemoteManagerCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := DialRemoteManager(ctx, "127.0.0.1:9999"); !errors.Is(err, context.Canceled) {
		t.Fatalf("DialRemoteManager(canceled) err = %v, want context.Canceled", err)
	}
}

func TestGRPC_SubscribeClosedBusAndOnCloseUnregister(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()
	target := startTestGRPCBus(t, "127.0.0.1:0", mgr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	b, err := DialTenant(ctx, target, "t-onclose")
	if err != nil {
		t.Fatalf("DialTenant: %v", err)
	}

	var removedCalls, keptCalls, lateCalls atomic.Int32
	unreg := b.OnClose(func() { removedCalls.Add(1) })
	b.OnClose(func() { keptCalls.Add(1) })
	unreg()
	unreg()

	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if removedCalls.Load() != 0 {
		t.Fatalf("unregistered remote OnClose fired %d times, want 0", removedCalls.Load())
	}
	if keptCalls.Load() != 1 {
		t.Fatalf("kept remote OnClose fired %d times, want 1", keptCalls.Load())
	}
	lateUnreg := b.OnClose(func() { lateCalls.Add(1) })
	lateUnreg()
	if lateCalls.Load() != 1 {
		t.Fatalf("post-Close remote OnClose fired %d times, want 1", lateCalls.Load())
	}
	if _, err := Subscribe[textPayload](ctx, b, "x.y", func(context.Context, Event[textPayload]) error {
		return nil
	}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Subscribe on closed remote bus = %v, want ErrClosed", err)
	}
}

func TestGRPC_SubscribeCallerCancelDoesNotFireDisconnect(t *testing.T) {
	handler := &scriptedBusHandler{allowAdds: 0}
	target := startScriptedGRPCBus(t, handler)

	var disconnects atomic.Int32
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	b, err := DialTenant(ctx, target, "t-cancel",
		WithControlTimeout(2*time.Second),
		WithDisconnectHook(func(error) { disconnects.Add(1) }),
	)
	if err != nil {
		t.Fatalf("DialTenant: %v", err)
	}
	defer b.Close()

	subCtx, subCancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer subCancel()
	_, err = Subscribe[textPayload](subCtx, b, "slow.ack", func(context.Context, Event[textPayload]) error {
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Subscribe err = %v, want DeadlineExceeded", err)
	}
	time.Sleep(40 * time.Millisecond)
	if disconnects.Load() != 0 {
		t.Fatalf("caller-canceled Subscribe fired disconnect %d times, want 0", disconnects.Load())
	}
}
