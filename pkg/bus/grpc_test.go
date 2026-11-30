package bus

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
)

func startTestGRPCBus(t *testing.T, addr string, mgr *Manager, opts ...ServerOption) string {
	t.Helper()
	ln, err := Listen(addr)
	if err != nil {
		t.Fatalf("Listen(%q): %v", addr, err)
	}
	srv := NewServer(mgr, opts...).HTTPServer(addr)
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
	if _, ok := parseUnixAddr(addr); ok {
		return addr
	}
	return ln.Addr().String()
}

func TestGRPC_PublishSubscribePatternsAndTrace(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()
	target := startTestGRPCBus(t, "127.0.0.1:0", mgr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	clientBus, err := DialTenant(ctx, target, "t1")
	if err != nil {
		t.Fatalf("DialTenant: %v", err)
	}
	defer clientBus.Close()

	chStar := make(chan Event[textPayload], 8)
	chAgent := make(chan Event[textPayload], 8)
	chExact := make(chan Event[textPayload], 8)
	subText(clientBus, "*", chStar)
	subText(clientBus, "agent.*", chAgent)
	subText(clientBus, "tools.completed", chExact)

	tracedCtx := WithTrace(ctx, "trace-abc-123")
	seq1, err := Publish(clientBus, tracedCtx, "agent.user_input", "a1", textPayload{Text: "hello"})
	if err != nil {
		t.Fatalf("Publish 1: %v", err)
	}
	seq2, err := Publish(mgr.Bus("t1"), tracedCtx, "tools.completed", "a1", textPayload{Text: "done"})
	if err != nil {
		t.Fatalf("Publish 2 (host->container): %v", err)
	}

	e1 := recvEvent(t, chStar, 2*time.Second)
	e2 := recvEvent(t, chStar, 2*time.Second)
	if e1.Seq != seq1 || e2.Seq != seq2 {
		t.Fatalf("seqs = (%d, %d), want (%d, %d)", e1.Seq, e2.Seq, seq1, seq2)
	}
	if e1.TraceID != "trace-abc-123" || e2.TraceID != "trace-abc-123" {
		t.Errorf("trace IDs = (%q, %q), want trace-abc-123", e1.TraceID, e2.TraceID)
	}
	if e1.Type != "agent.user_input" || e2.Type != "tools.completed" {
		t.Errorf("star got (%q, %q)", e1.Type, e2.Type)
	}
	if got := recvEvent(t, chAgent, 2*time.Second); got.Payload.Text != "hello" {
		t.Errorf("agent.* got %+v, want hello", got)
	}
	assertSilent(t, chAgent, 150*time.Millisecond)
	if got := recvEvent(t, chExact, 2*time.Second); got.Payload.Text != "done" {
		t.Errorf("exact got %+v, want done", got)
	}
	assertSilent(t, chExact, 150*time.Millisecond)
}

func TestGRPC_UnixDomainSocket_PinnedTenantIsolation(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()

	sock := "unix://" + filepath.Join(t.TempDir(), "t1-gvisor.sock")
	startTestGRPCBus(t, sock, mgr, WithPinnedTenant("t1"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Authorized tenant t1 connects over the UDS socket.
	b1, err := DialTenant(ctx, sock, "t1")
	if err != nil {
		t.Fatalf("DialTenant(t1): %v", err)
	}
	defer b1.Close()

	hostT1Ch := make(chan Event[textPayload], 4)
	hostT2Ch := make(chan Event[textPayload], 4)
	containerT1Ch := make(chan Event[textPayload], 4)
	subText(mgr.Bus("t1"), "*", hostT1Ch)
	subText(mgr.Bus("t2"), "*", hostT2Ch)
	subText(b1, "config.*", containerT1Ch)

	// Host -> Container over UDS.
	if _, err := Publish(mgr.Bus("t1"), ctx, "config.changed", "", textPayload{Text: "v2"}); err != nil {
		t.Fatalf("host Publish: %v", err)
	}
	if got := recvEvent(t, containerT1Ch, 2*time.Second); got.Payload.Text != "v2" {
		t.Errorf("container got %+v, want v2", got)
	}

	// Container -> Host over UDS.
	if _, err := Publish(b1, ctx, "agent.user_input", "a1", textPayload{Text: "from-sandbox"}); err != nil {
		t.Fatalf("container Publish: %v", err)
	}
	// Drain config.changed on hostT1Ch first, then expect agent.user_input.
	_ = recvEvent(t, hostT1Ch, 2*time.Second)
	if got := recvEvent(t, hostT1Ch, 2*time.Second); got.Payload.Text != "from-sandbox" {
		t.Errorf("host t1 got %+v, want from-sandbox", got)
	}

	// Compromised process in t1's gVisor sandbox attempts to dial/publish as t2.
	if _, err := DialTenant(ctx, sock, "t2"); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("DialTenant(t2) on t1 socket: err = %v (code=%v), want PermissionDenied", err, connect.CodeOf(err))
	}

	rogueMgr, err := DialRemoteManager(sock)
	if err != nil {
		t.Fatalf("DialRemoteManager: %v", err)
	}
	defer rogueMgr.Close()
	if _, err := Publish(rogueMgr.Bus("t2"), ctx, "agent.user_input", "a1", textPayload{Text: "spoof"}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("rogue Publish(t2): err = %v (code=%v), want PermissionDenied", err, connect.CodeOf(err))
	}
	assertSilent(t, hostT2Ch, 200*time.Millisecond)
}

func TestGRPC_SubscribeReadyBarrier(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()
	target := startTestGRPCBus(t, "127.0.0.1:0", mgr)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	b, err := DialTenant(ctx, target, "t-barrier")
	if err != nil {
		t.Fatalf("DialTenant: %v", err)
	}
	defer b.Close()

	for i := range 100 {
		ch := make(chan Event[numPayload], 1)
		topic := "barrier.topic." + strconv.Itoa(i)
		unsub := Subscribe[numPayload](b, topic, func(_ context.Context, e Event[numPayload]) error {
			ch <- e
			return nil
		})
		if _, err := Publish(b, ctx, Type(topic), "a1", numPayload{N: i}); err != nil {
			t.Fatalf("iter %d Publish: %v", i, err)
		}
		got := recvEvent(t, ch, 2*time.Second)
		if got.Payload.N != i {
			t.Fatalf("iter %d: got %d, want %d", i, got.Payload.N, i)
		}
		unsub()
	}
}

func TestGRPC_PerAgentFIFOAcrossWildcardsAndReentrantPublish(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()
	target := startTestGRPCBus(t, "127.0.0.1:0", mgr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	b, err := DialTenant(ctx, target, "t-fifo")
	if err != nil {
		t.Fatalf("DialTenant: %v", err)
	}
	defer b.Close()

	var mu sync.Mutex
	var steps []int

	// Subscriber 1: wildcard "agent.*" folding state on agent "a1".
	Subscribe[numPayload](b, "agent.*", func(_ context.Context, e Event[numPayload]) error {
		mu.Lock()
		steps = append(steps, e.Payload.N)
		mu.Unlock()
		return nil
	})

	// Subscriber 2: exact "ctxmgr.assemble" reading folded state and re-entrantly
	// calling Publish("ctxmgr.assembled") inside the agent worker goroutine.
	Subscribe[numPayload](b, "ctxmgr.assemble", func(_ context.Context, e Event[numPayload]) error {
		mu.Lock()
		count := len(steps)
		ordered := true
		for i, v := range steps {
			if v != i {
				ordered = false
				break
			}
		}
		mu.Unlock()
		if !ordered {
			return errors.New("out-of-order steps")
		}
		_, err := Publish(b, WithTrace(context.Background(), e.TraceID), "ctxmgr.assembled", e.AgentID, numPayload{N: count})
		return err
	})

	replyCh := make(chan Event[numPayload], 1)
	unsubReply := Subscribe[numPayload](b, "ctxmgr.assembled", func(_ context.Context, e Event[numPayload]) error {
		replyCh <- e
		return nil
	})
	defer unsubReply()

	const total = 30
	for i := range total {
		if _, err := Publish(b, ctx, "agent.step", "a1", numPayload{N: i}); err != nil {
			t.Fatalf("Publish step %d: %v", i, err)
		}
	}
	if _, err := Publish(b, WithTrace(ctx, "req-1"), "ctxmgr.assemble", "a1", numPayload{N: -1}); err != nil {
		t.Fatalf("Publish assemble: %v", err)
	}

	reply := recvEvent(t, replyCh, 3*time.Second)
	if reply.TraceID != "req-1" {
		t.Errorf("reply TraceID = %q, want req-1", reply.TraceID)
	}
	if reply.Payload.N != total {
		t.Errorf("assembled step count = %d, want %d (FIFO violated)", reply.Payload.N, total)
	}
}

func TestGRPC_RemoteManagerCloseTenantPropagatesHooks(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()
	target := startTestGRPCBus(t, "127.0.0.1:0", mgr)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	workerBus, err := DialTenant(ctx, target, "t-close")
	if err != nil {
		t.Fatalf("DialTenant: %v", err)
	}
	defer workerBus.Close()

	var hookCalls atomic.Int32
	hookDone := make(chan struct{})
	workerBus.OnClose(func() {
		if hookCalls.Add(1) == 1 {
			close(hookDone)
		}
	})

	remoteMgr, err := DialRemoteManager(target)
	if err != nil {
		t.Fatalf("DialRemoteManager: %v", err)
	}
	defer remoteMgr.Close()

	// Ensure remoteMgr also works end-to-end before teardown.
	ch := make(chan Event[textPayload], 1)
	subText(workerBus, "ping", ch)
	if _, err := Publish(remoteMgr.Bus("t-close"), ctx, "ping", "a1", textPayload{Text: "ok"}); err != nil {
		t.Fatalf("remoteMgr Publish: %v", err)
	}
	if got := recvEvent(t, ch, 2*time.Second); got.Payload.Text != "ok" {
		t.Fatalf("got %+v, want ok", got)
	}

	// Control plane tears down tenant -> workerBus receives BusClosed frame,
	// runs OnClose hooks, and rejects future Publish with ErrClosed.
	remoteMgr.CloseTenant("t-close")

	select {
	case <-hookDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for workerBus OnClose hook after CloseTenant")
	}
	if hookCalls.Load() != 1 {
		t.Errorf("OnClose calls = %d, want 1", hookCalls.Load())
	}
	if _, err := Publish(workerBus, ctx, "ping", "a1", textPayload{Text: "after"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Publish after CloseTenant: err = %v, want ErrClosed", err)
	}
}
