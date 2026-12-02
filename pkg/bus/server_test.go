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

	"anyagent/pkg/bus/buspb"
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
	subText(t, clientBus, "*", chStar)
	subText(t, clientBus, "agent.*", chAgent)
	subText(t, clientBus, "tools.completed", chExact)

	tracedCtx := WithCorrelationID(ctx, "trace-abc-123")
	seq1, err := Publish(tracedCtx, clientBus, "agent.user_input", "a1", textPayload{Text: "hello"})
	if err != nil {
		t.Fatalf("Publish 1: %v", err)
	}
	seq2, err := Publish(tracedCtx, mgr.Bus("t1"), "tools.completed", "a1", textPayload{Text: "done"})
	if err != nil {
		t.Fatalf("Publish 2 (host->container): %v", err)
	}

	e1 := recvEvent(t, chStar, 2*time.Second)
	e2 := recvEvent(t, chStar, 2*time.Second)
	if e1.Seq != seq1 || e2.Seq != seq2 {
		t.Fatalf("seqs = (%d, %d), want (%d, %d)", e1.Seq, e2.Seq, seq1, seq2)
	}
	if e1.CorrelationID != "trace-abc-123" || e2.CorrelationID != "trace-abc-123" {
		t.Errorf("correlation IDs = (%q, %q), want trace-abc-123", e1.CorrelationID, e2.CorrelationID)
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
	subText(t, mgr.Bus("t1"), "*", hostT1Ch)
	subText(t, mgr.Bus("t2"), "*", hostT2Ch)
	subText(t, b1, "config.*", containerT1Ch)

	// Host -> Container over UDS.
	if _, err := Publish(ctx, mgr.Bus("t1"), "config.changed", "", textPayload{Text: "v2"}); err != nil {
		t.Fatalf("host Publish: %v", err)
	}
	if got := recvEvent(t, containerT1Ch, 2*time.Second); got.Payload.Text != "v2" {
		t.Errorf("container got %+v, want v2", got)
	}

	// Container -> Host over UDS.
	if _, err := Publish(ctx, b1, "agent.user_input", "a1", textPayload{Text: "from-sandbox"}); err != nil {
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

	rogueMgr, err := DialRemoteManager(ctx, sock)
	if err != nil {
		t.Fatalf("DialRemoteManager: %v", err)
	}
	defer rogueMgr.Close()
	if _, err := Publish(ctx, rogueMgr.Bus("t2"), "agent.user_input", "a1", textPayload{Text: "spoof"}); connect.CodeOf(err) != connect.CodePermissionDenied {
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
		unsub, err := Subscribe[numPayload](ctx, b, topic, func(_ context.Context, e Event[numPayload]) error {
			ch <- e
			return nil
		})
		if err != nil {
			t.Fatalf("iter %d Subscribe: %v", i, err)
		}
		if _, err := Publish(ctx, b, Type(topic), "a1", numPayload{N: i}); err != nil {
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
	if _, err := Subscribe[numPayload](ctx, b, "agent.*", func(_ context.Context, e Event[numPayload]) error {
		mu.Lock()
		steps = append(steps, e.Payload.N)
		mu.Unlock()
		return nil
	}); err != nil {
		t.Fatalf("Subscribe agent.*: %v", err)
	}

	// Subscriber 2: exact "ctxmgr.assemble" reading folded state and re-entrantly
	// calling Publish("ctxmgr.assembled") inside the agent worker goroutine.
	if _, err := Subscribe[numPayload](ctx, b, "ctxmgr.assemble", func(_ context.Context, e Event[numPayload]) error {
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
		_, err := Publish(WithCorrelationID(context.Background(), e.CorrelationID), b, "ctxmgr.assembled", e.AgentID, numPayload{N: count})
		return err
	}); err != nil {
		t.Fatalf("Subscribe ctxmgr.assemble: %v", err)
	}

	replyCh := make(chan Event[numPayload], 1)
	unsubReply, err := Subscribe[numPayload](ctx, b, "ctxmgr.assembled", func(_ context.Context, e Event[numPayload]) error {
		replyCh <- e
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe ctxmgr.assembled: %v", err)
	}
	defer unsubReply()

	const total = 30
	for i := range total {
		if _, err := Publish(ctx, b, "agent.step", "a1", numPayload{N: i}); err != nil {
			t.Fatalf("Publish step %d: %v", i, err)
		}
	}
	if _, err := Publish(WithCorrelationID(ctx, "req-1"), b, "ctxmgr.assemble", "a1", numPayload{N: -1}); err != nil {
		t.Fatalf("Publish assemble: %v", err)
	}

	reply := recvEvent(t, replyCh, 3*time.Second)
	if reply.CorrelationID != "req-1" {
		t.Errorf("reply CorrelationID = %q, want req-1", reply.CorrelationID)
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

	remoteMgr, err := DialRemoteManager(ctx, target)
	if err != nil {
		t.Fatalf("DialRemoteManager: %v", err)
	}
	defer remoteMgr.Close()

	// Ensure remoteMgr also works end-to-end before teardown.
	ch := make(chan Event[textPayload], 1)
	subText(t, workerBus, "ping", ch)
	if _, err := Publish(ctx, remoteMgr.Bus("t-close"), "ping", "a1", textPayload{Text: "ok"}); err != nil {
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
	if _, err := Publish(ctx, workerBus, "ping", "a1", textPayload{Text: "after"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Publish after CloseTenant: err = %v, want ErrClosed", err)
	}
}

func TestGRPC_RemoteCloseTenantAbsentLocallyStillForwardsWithoutLocalHook(t *testing.T) {
	serverMgr := NewManager()
	defer serverMgr.Close()
	var serverClosed atomic.Int32
	serverMgr.OnCloseTenant(func(tid string) {
		if tid == "t-only-server" {
			serverClosed.Add(1)
		}
	})
	// Create tenant on server side only.
	_ = serverMgr.Bus("t-only-server")

	target := startTestGRPCBus(t, "127.0.0.1:0", serverMgr)
	remoteMgr, err := DialRemoteManager(context.Background(), target)
	if err != nil {
		t.Fatalf("DialRemoteManager: %v", err)
	}
	defer remoteMgr.Close()

	var localClosed atomic.Int32
	remoteMgr.OnCloseTenant(func(string) {
		localClosed.Add(1)
	})

	remoteMgr.CloseTenant("t-only-server")
	if localClosed.Load() != 0 {
		t.Fatalf("remoteMgr local OnCloseTenant calls = %d, want 0 for locally absent tenant", localClosed.Load())
	}
	if serverClosed.Load() != 1 {
		t.Fatalf("serverMgr OnCloseTenant calls = %d, want 1", serverClosed.Load())
	}
}

func TestGRPC_ServerTenantAuthorizerEnforcement(t *testing.T) {
	t.Run("custom_authorizer_auth_override_and_empty_resolution", func(t *testing.T) {
		mgr := NewManager()
		defer mgr.Close()

		auth := func(_ context.Context, h http.Header, _ string) (string, error) {
			switch h.Get("Authorization") {
			case "":
				return "", connect.NewError(connect.CodeUnauthenticated, errors.New("missing token"))
			case "Bearer bad":
				return "", errors.New("plain forbidden error")
			case "Bearer empty":
				return "", nil
			case "Bearer alice":
				return "tenant-alice", nil
			default:
				return "", connect.NewError(connect.CodePermissionDenied, errors.New("unknown token"))
			}
		}
		target := startTestGRPCBus(t, "127.0.0.1:0", mgr, WithTenantAuthorizer(auth))

		rpc, cleanup, err := dialRPC(target, resolveClientConfig(nil))
		if err != nil {
			t.Fatalf("dialRPC: %v", err)
		}
		defer cleanup()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		// 1. Missing token -> preserves CodeUnauthenticated on Publish and CloseTenant.
		req := connect.NewRequest(&buspb.PublishRequest{TenantId: "tenant-alice", Type: "a.b", Payload: []byte(`{}`)})
		if _, err := rpc.Publish(ctx, req); connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("Publish without token: code=%v err=%v, want Unauthenticated", connect.CodeOf(err), err)
		}
		closeReq := connect.NewRequest(&buspb.CloseTenantRequest{TenantId: "tenant-alice"})
		if _, err := rpc.CloseTenant(ctx, closeReq); connect.CodeOf(err) != connect.CodeUnauthenticated {
			t.Fatalf("CloseTenant without token: code=%v err=%v, want Unauthenticated", connect.CodeOf(err), err)
		}

		// 2. Non-connect error from authorizer -> wrapped as CodePermissionDenied.
		badReq := connect.NewRequest(&buspb.PublishRequest{TenantId: "tenant-alice", Type: "a.b", Payload: []byte(`{}`)})
		badReq.Header().Set("Authorization", "Bearer bad")
		if _, err := rpc.Publish(ctx, badReq); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("Publish with bad token: code=%v err=%v, want PermissionDenied", connect.CodeOf(err), err)
		}

		// 3. Authorizer returning empty tenantID -> CodeInvalidArgument.
		emptyReq := connect.NewRequest(&buspb.PublishRequest{TenantId: "tenant-alice", Type: "a.b", Payload: []byte(`{}`)})
		emptyReq.Header().Set("Authorization", "Bearer empty")
		if _, err := rpc.Publish(ctx, emptyReq); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("Publish with empty resolved tenant: code=%v err=%v, want InvalidArgument", connect.CodeOf(err), err)
		}

		// 4. Authorizer overrides requested tenant -> routes to tenant-alice, not tenant-spoofed.
		aliceCh := make(chan Event[textPayload], 1)
		spoofCh := make(chan Event[textPayload], 1)
		subText(t, mgr.Bus("tenant-alice"), "auth.test", aliceCh)
		subText(t, mgr.Bus("tenant-spoofed"), "auth.test", spoofCh)

		okReq := connect.NewRequest(&buspb.PublishRequest{
			TenantId: "tenant-spoofed",
			Type:     "auth.test",
			AgentId:  "a1",
			Payload:  []byte(`{"Text":"routed-to-alice"}`),
		})
		okReq.Header().Set("Authorization", "Bearer alice")
		if _, err := rpc.Publish(ctx, okReq); err != nil {
			t.Fatalf("Publish as alice: %v", err)
		}
		if got := recvEvent(t, aliceCh, 2*time.Second); got.Payload.Text != "routed-to-alice" {
			t.Fatalf("alice got %+v, want routed-to-alice", got)
		}
		assertSilent(t, spoofCh, 100*time.Millisecond)
	})

	t.Run("default_resolver_rejects_mismatch_empty_invalid_json_and_stream_switch", func(t *testing.T) {
		mgr := NewManager()
		defer mgr.Close()
		target := startTestGRPCBus(t, "127.0.0.1:0", mgr)

		rpc, cleanup, err := dialRPC(target, resolveClientConfig(nil))
		if err != nil {
			t.Fatalf("dialRPC: %v", err)
		}
		defer cleanup()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		// Mismatched header vs body tenant.
		mismatch := connect.NewRequest(&buspb.PublishRequest{TenantId: "t2", Type: "x.y", Payload: []byte(`{}`)})
		mismatch.Header().Set(HeaderTenantID, "t1")
		if _, err := rpc.Publish(ctx, mismatch); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("mismatch Publish code=%v, want PermissionDenied", connect.CodeOf(err))
		}

		// Missing tenant in both header and body.
		noTenant := connect.NewRequest(&buspb.PublishRequest{Type: "x.y", Payload: []byte(`{}`)})
		if _, err := rpc.Publish(ctx, noTenant); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("empty tenant Publish code=%v, want InvalidArgument", connect.CodeOf(err))
		}

		// Invalid JSON payload.
		badJSON := connect.NewRequest(&buspb.PublishRequest{TenantId: "t1", Type: "x.y", Payload: []byte(`{not-json`)})
		if _, err := rpc.Publish(ctx, badJSON); connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("invalid JSON Publish code=%v, want InvalidArgument", connect.CodeOf(err))
		}

		// Stream mid-flight tenant switch rejected with CodePermissionDenied.
		st := rpc.Stream(ctx)
		st.RequestHeader().Set(HeaderTenantID, "t1")
		if err := st.Send(&buspb.StreamRequest{TenantId: "t1", ReqId: 1, Action: buspb.SubAction_SUB_ACTION_UNSPECIFIED}); err != nil {
			t.Fatalf("Stream Send 1: %v", err)
		}
		if _, err := st.Receive(); err != nil {
			t.Fatalf("Stream Receive ack 1: %v", err)
		}
		if err := st.Send(&buspb.StreamRequest{TenantId: "t2", ReqId: 2, Action: buspb.SubAction_SUB_ACTION_ADD, Pattern: "*"}); err != nil {
			t.Fatalf("Stream Send 2: %v", err)
		}
		if _, err := st.Receive(); connect.CodeOf(err) != connect.CodePermissionDenied {
			t.Fatalf("Stream tenant switch code=%v err=%v, want PermissionDenied", connect.CodeOf(err), err)
		}
	})
}

func TestGRPC_AuthTokenAndHTTPHandler(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()

	ln, err := Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	srv := NewH2CServer(ln.Addr().String(), NewHTTPHandler(mgr,
		WithServerAuthToken("bus-secret"),
		WithDisableCloseTenant(),
		WithRequireTenantHeader(),
	))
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
	target := ln.Addr().String()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Missing token -> ErrUnauthenticated.
	if _, err := DialTenant(ctx, target, "t1"); !errors.Is(err, ErrUnauthenticated) || !IsNonRetryable(err) {
		t.Fatalf("DialTenant(no token) err = %v, want ErrUnauthenticated", err)
	}

	// Wrong token -> ErrUnauthenticated.
	if _, err := DialTenant(ctx, target, "t1", WithClientAuthToken("wrong-secret")); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("DialTenant(wrong token) err = %v, want ErrUnauthenticated", err)
	}

	// Wrong token on Publish via DialRemoteManager -> ErrUnauthenticated.
	badMgr, err := DialRemoteManager(ctx, target, WithClientAuthToken("wrong-secret"))
	if err != nil {
		t.Fatalf("DialRemoteManager(wrong): %v", err)
	}
	defer badMgr.Close()
	if _, err := Publish(ctx, badMgr.Bus("t1"), "auth.msg", "a1", textPayload{Text: "nope"}); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("Publish(wrong token) err = %v, want ErrUnauthenticated", err)
	}

	// Matching token -> Publish and Subscribe succeed end-to-end.
	clientBus, err := DialTenant(ctx, target, "t1", WithClientAuthToken("bus-secret"))
	if err != nil {
		t.Fatalf("DialTenant(valid token): %v", err)
	}
	defer clientBus.Close()

	clientCh := make(chan Event[textPayload], 2)
	hostCh := make(chan Event[textPayload], 2)
	subText(t, clientBus, "auth.*", clientCh)
	subText(t, mgr.Bus("t1"), "auth.*", hostCh)

	if _, err := Publish(ctx, clientBus, "auth.up", "a1", textPayload{Text: "from-client"}); err != nil {
		t.Fatalf("Publish client->host: %v", err)
	}
	if got := recvEvent(t, hostCh, 2*time.Second); got.Payload.Text != "from-client" {
		t.Fatalf("host got %+v, want from-client", got)
	}
	if got := recvEvent(t, clientCh, 2*time.Second); got.Payload.Text != "from-client" {
		t.Fatalf("client echo got %+v, want from-client", got)
	}

	if _, err := Publish(ctx, mgr.Bus("t1"), "auth.down", "a1", textPayload{Text: "from-host"}); err != nil {
		t.Fatalf("Publish host->client: %v", err)
	}
	if got := recvEvent(t, clientCh, 2*time.Second); got.Payload.Text != "from-host" {
		t.Fatalf("client got %+v, want from-host", got)
	}

	// WithDisableCloseTenant prevents remote CloseTenant from closing the server tenant.
	okMgr, err := DialRemoteManager(ctx, target, WithClientAuthToken("bus-secret"))
	if err != nil {
		t.Fatalf("DialRemoteManager(valid): %v", err)
	}
	defer okMgr.Close()
	okMgr.CloseTenant("t1")
	if _, err := Publish(ctx, clientBus, "auth.still_open", "a1", textPayload{Text: "alive"}); err != nil {
		t.Fatalf("Publish after disabled CloseTenant failed: %v", err)
	}

	// Composing WithServerAuthToken + WithPinnedTenant enforces both checks.
	pinnedTarget := startTestGRPCBus(t, "127.0.0.1:0", mgr, WithServerAuthToken("pin-secret"), WithPinnedTenant("t1"))
	if _, err := DialTenant(ctx, pinnedTarget, "t1", WithClientAuthToken("wrong")); !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("pinned wrong token err = %v, want ErrUnauthenticated", err)
	}
	if _, err := DialTenant(ctx, pinnedTarget, "t2", WithClientAuthToken("pin-secret")); !errors.Is(err, ErrPermissionDenied) {
		t.Fatalf("pinned wrong tenant err = %v, want ErrPermissionDenied", err)
	}
	pinnedBus, err := DialTenant(ctx, pinnedTarget, "t1", WithClientAuthToken("pin-secret"))
	if err != nil {
		t.Fatalf("pinned valid DialTenant: %v", err)
	}
	_ = pinnedBus.Close()
}

func TestGRPC_StreamChecksAuthBeforeFirstFrame(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()
	target := startTestGRPCBus(t, "127.0.0.1:0", mgr, WithServerAuthToken("top-secret"))

	rpc, cleanup, err := dialRPC(target, resolveClientConfig(nil))
	if err != nil {
		t.Fatalf("dialRPC: %v", err)
	}
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	st := rpc.Stream(ctx)
	if err := st.CloseRequest(); err != nil {
		t.Fatalf("CloseRequest: %v", err)
	}
	_, err = st.Receive()
	if connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("unauthenticated empty Stream Receive err = %v (code %v), want CodeUnauthenticated", err, connect.CodeOf(err))
	}
}

func TestGRPC_RequireTenantHeaderComposesWithChainedAuthorizers(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()
	var secondCalled atomic.Int32
	target := startTestGRPCBus(t, "127.0.0.1:0", mgr,
		WithRequireTenantHeader(),
		WithTenantAuthorizer(func(_ context.Context, _ http.Header, req string) (string, error) {
			return req, nil
		}),
		WithTenantAuthorizer(func(_ context.Context, _ http.Header, req string) (string, error) {
			secondCalled.Add(1)
			if req != "allowed" {
				return "", ErrPermissionDenied
			}
			return req, nil
		}),
	)

	rpc, cleanup, err := dialRPC(target, resolveClientConfig(nil))
	if err != nil {
		t.Fatalf("dialRPC: %v", err)
	}
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Missing X-Anyagent-Tenant header must fail even though authorizers are installed.
	req := connect.NewRequest(&buspb.PublishRequest{TenantId: "allowed", Type: "a.b", Payload: []byte(`{}`)})
	if _, err := rpc.Publish(ctx, req); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("missing header err = %v (code %v), want PermissionDenied", err, connect.CodeOf(err))
	}
	if secondCalled.Load() != 0 {
		t.Fatalf("authorizers should not run before requireTenantHeader check")
	}

	// Header present but denied by second chained authorizer.
	req2 := connect.NewRequest(&buspb.PublishRequest{TenantId: "denied", Type: "a.b", Payload: []byte(`{}`)})
	req2.Header().Set(HeaderTenantID, "denied")
	if _, err := rpc.Publish(ctx, req2); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("second authorizer deny err = %v (code %v), want PermissionDenied", err, connect.CodeOf(err))
	}

	// Header present and allowed by both authorizers.
	req3 := connect.NewRequest(&buspb.PublishRequest{TenantId: "allowed", Type: "a.b", Payload: []byte(`{}`)})
	req3.Header().Set(HeaderTenantID, "allowed")
	if _, err := rpc.Publish(ctx, req3); err != nil {
		t.Fatalf("allowed publish err = %v, want nil", err)
	}
	if secondCalled.Load() != 2 {
		t.Fatalf("second authorizer called %d times, want 2", secondCalled.Load())
	}
}
