package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"anyagent/pkg/bus"
	"anyagent/pkg/webproto/rpc"
)

type funcRestorer struct {
	prepare func(ctx context.Context, tenantID, deadNode string, nextGen uint64) (*RestoreSpec, func(context.Context, RestoreTarget), error)
	restore func(ctx context.Context, target RestoreTarget) error
}

func (f funcRestorer) Prepare(ctx context.Context, tenantID, deadNode string, nextGen uint64) (*RestoreSpec, func(context.Context, RestoreTarget), error) {
	if f.prepare != nil {
		return f.prepare(ctx, tenantID, deadNode, nextGen)
	}
	return nil, nil, nil
}

func (f funcRestorer) Restore(ctx context.Context, target RestoreTarget) error {
	if f.restore != nil {
		return f.restore(ctx, target)
	}
	return nil
}

func startTestWorkerBus(t *testing.T, opts ...bus.ServerOption) (string, *bus.Manager, func()) {
	t.Helper()
	ln, err := bus.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("bus.Listen: %v", err)
	}
	wm := bus.NewManager()
	ws := bus.NewH2CServer(ln.Addr().String(), bus.NewHTTPHandler(wm, opts...))
	go func() {
		if err := ws.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("worker Serve: %v", err)
		}
	}()
	return ln.Addr().String(), wm, func() {
		_ = ws.Close()
		_ = wm.Close()
	}
}

func TestOutboundQueueBackpressureRejectsExcessFramesWhileBooting(t *testing.T) {
	k8sSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"apiVersion":"agents.x-k8s.io/v1beta1","kind":"Sandbox","metadata":{"name":"sbx","namespace":"anyagent"}}`))
	}))
	defer k8sSrv.Close()

	k8sClient, err := NewK8sClient(K8sConfig{
		APIServer:   k8sSrv.URL,
		Namespace:   "anyagent",
		WorkerImage: "anyagent:test",
	})
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}

	mgr, err := NewManager(Options{
		K8s:              k8sClient,
		ReadyTimeout:     5 * time.Second,
		PollInterval:     200 * time.Millisecond,
		HealthInterval:   -1,
		MaxPendingFrames: 1,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer mgr.Close()

	buses := bus.NewManager()
	defer buses.Close()
	mgr.AttachManager(buses)

	tb := buses.Bus("t-overflow")
	// Fill the single pending queue slot; confirm the event was dispatched on the
	// local bus via a trailing subscriber on the same queue before sending the
	// overflow RPC.
	seeded := make(chan struct{}, 1)
	unsub, err := bus.Subscribe[map[string]string](context.Background(), tb, "config.loaded", func(_ context.Context, _ bus.Event[map[string]string]) error {
		select {
		case seeded <- struct{}{}:
		default:
		}
		return nil
	})
	if err != nil {
		t.Fatalf("bus.Subscribe: %v", err)
	}
	defer unsub()

	if _, err := bus.Publish(context.Background(), tb, "config.loaded", "", map[string]string{"k": "v"}); err != nil {
		t.Fatalf("seed publish: %v", err)
	}
	select {
	case <-seeded:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for seed frame dispatch")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err = rpc.Call[struct{}, json.RawMessage](ctx, tb, rpc.EventSessionList, struct{}{})
	var se *rpc.StatusError
	if !errors.As(err, &se) || se.Status != http.StatusServiceUnavailable || se.Message != "sandbox outbound queue full" {
		t.Fatalf("rpc.Call err = %#v, want 503 \"sandbox outbound queue full\"", err)
	}
}

func TestWarmPoolRejectsRestoreSpecAndEnsureCRConflict404WrapsNotFound(t *testing.T) {
	ctx := context.Background()

	// Warm-pool client must reject non-nil RestoreSpec explicitly.
	warmClient, err := NewK8sClient(K8sConfig{
		APIServer:    "http://127.0.0.1:1",
		Namespace:    "anyagent",
		WarmPoolName: "pool-a",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := warmClient.waitReady(ctx, "t1", 5*time.Millisecond, &RestoreSpec{NodeName: "n1"}); err == nil {
		t.Fatal("waitReady with RestoreSpec in warm-pool mode succeeded, want error")
	}

	// ensureCR conflict followed by 404 refetch must wrap errK8sNotFound cleanly.
	k8sSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPost:
			w.WriteHeader(http.StatusConflict)
		}
	}))
	defer k8sSrv.Close()

	client, err := NewK8sClient(K8sConfig{APIServer: k8sSrv.URL, Namespace: "anyagent"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.ensureSandbox(ctx, "t-conflict", nil)
	if !errors.Is(err, errK8sNotFound) {
		t.Fatalf("ensureSandbox conflict+404 err = %v, want errK8sNotFound", err)
	}
	if strings.Contains(err.Error(), "%!w") {
		t.Fatalf("ensureSandbox error wrapped nil: %v", err)
	}
}

func TestRecoveryLoopBacksOffAndCircuitBreaksToFailed(t *testing.T) {
	var (
		mu         sync.Mutex
		provisions atomic.Int32
		sbxExists  bool
		workerAddr string
		stopCur    func()
	)
	t.Cleanup(func() {
		mu.Lock()
		fn := stopCur
		mu.Unlock()
		if fn != nil {
			fn()
		}
	})

	k8sSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		const prefix = "/apis/agents.x-k8s.io/v1beta1/namespaces/anyagent/sandboxes"
		switch {
		case r.Method == http.MethodPost && r.URL.Path == prefix:
			var sbx sandboxCR
			_ = json.NewDecoder(r.Body).Decode(&sbx)
			addr, _, stop := startTestWorkerBus(t)
			mu.Lock()
			if stopCur != nil {
				stopCur()
			}
			stopCur = stop
			workerAddr = addr
			sbxExists = true
			mu.Unlock()
			provisions.Add(1)
			sbx.Status = sandboxStatus{
				PodIPs:     []string{addr},
				NodeName:   "n1",
				Conditions: []condition{{Type: "Ready", Status: "True"}},
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(sbx)

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, prefix+"/"):
			mu.Lock()
			exists := sbxExists
			addr := workerAddr
			mu.Unlock()
			if !exists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(sandboxCR{
				Metadata: objectMeta{Name: strings.TrimPrefix(r.URL.Path, prefix+"/")},
				Status: sandboxStatus{
					PodIPs:     []string{addr},
					NodeName:   "n1",
					Conditions: []condition{{Type: "Ready", Status: "True"}},
				},
			})

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, prefix+"/"):
			mu.Lock()
			sbxExists = false
			if stopCur != nil {
				stopCur()
				stopCur = nil
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/anyagent/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"metadata": map[string]any{"name": "pod-1", "uid": "uid-1"},
					"spec":     map[string]any{"nodeName": "n1"},
					"status": map[string]any{
						"phase":      "Running",
						"conditions": []map[string]any{{"type": "Ready", "status": "True"}},
						"containerStatuses": []map[string]any{{
							"name": "worker", "ready": true, "containerID": "containerd://cid-1",
						}},
					},
				}},
			})

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/")},
				"status":   map[string]any{"conditions": []map[string]any{{"type": "Ready", "status": "True"}}},
			})

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer k8sSrv.Close()

	k8sClient, err := NewK8sClient(K8sConfig{APIServer: k8sSrv.URL, Namespace: "anyagent"})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewManager(Options{
		K8s:                 k8sClient,
		ReadyTimeout:        2 * time.Second,
		PollInterval:        5 * time.Millisecond,
		HealthInterval:      -1,
		MaxRecoveryAttempts: 2,
		RecoveryBackoff:     5 * time.Millisecond,
		HealthySoakDuration: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	buses := bus.NewManager()
	defer buses.Close()
	mgr.AttachManager(buses)

	failedCh := make(chan StateChanged, 4)
	tb := buses.Bus("crash-loop")
	if _, err := bus.Subscribe(context.Background(), tb, string(EventStateChanged), func(_ context.Context, e bus.Event[StateChanged]) error {
		if e.Payload.State == StateRunning {
			mu.Lock()
			fn := stopCur
			mu.Unlock()
			if fn != nil {
				fn()
			}
		}
		if e.Payload.State == StateFailed {
			failedCh <- e.Payload
		}
		return nil
	}); err != nil {
		t.Fatalf("bus.Subscribe: %v", err)
	}

	select {
	case ev := <-failedCh:
		if !strings.Contains(ev.Reason, "exceeded max consecutive recovery attempts") {
			t.Fatalf("StateFailed reason = %q, want exceeded max consecutive recovery attempts", ev.Reason)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for crash-loop circuit breaker; provisions=%d", provisions.Load())
	}

	// 1 initial provision + 2 recovery attempts = 3 total provisions before circuit breaking.
	if got := provisions.Load(); got != 3 {
		t.Fatalf("provisions = %d, want 3 (1 initial + 2 recoveries)", got)
	}

	// Subsequent requests sent to a failed bridge must fail fast with 503 instead of hanging.
	callCtx, callCancel := context.WithTimeout(context.Background(), time.Second)
	defer callCancel()
	_, err = rpc.Call[struct{}, json.RawMessage](callCtx, tb, rpc.EventSessionList, struct{}{})
	var se *rpc.StatusError
	if !errors.As(err, &se) || se.Status != http.StatusServiceUnavailable {
		t.Fatalf("post-failure rpc.Call err = %#v, want 503", err)
	}
}

func TestDetectSandboxLossRecoverTenantAndStatuses(t *testing.T) {
	addr, _, stopWorker := startTestWorkerBus(t)
	defer stopWorker()

	var (
		mu        sync.Mutex
		sbxExists bool
		gen       int
		podPhase  = "Running"
		cid       = "cid-1"
		nodeName  = "node-1"
	)

	k8sSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		const prefix = "/apis/agents.x-k8s.io/v1beta1/namespaces/anyagent/sandboxes"
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == prefix:
			var sbx sandboxCR
			_ = json.NewDecoder(r.Body).Decode(&sbx)
			gen++
			sbxExists = true
			podPhase = "Running"
			cid = "cid-" + strconv.Itoa(gen)
			nodeName = "node-" + strconv.Itoa(gen)
			sbx.Status = sandboxStatus{
				PodIPs:     []string{addr},
				NodeName:   nodeName,
				Conditions: []condition{{Type: "Ready", Status: "True"}},
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(sbx)

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, prefix+"/"):
			if !sbxExists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(sandboxCR{
				Metadata: objectMeta{Name: strings.TrimPrefix(r.URL.Path, prefix+"/")},
				Status: sandboxStatus{
					PodIPs:     []string{addr},
					NodeName:   nodeName,
					Conditions: []condition{{Type: "Ready", Status: "True"}},
				},
			})

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, prefix+"/"):
			sbxExists = false
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/anyagent/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"metadata": map[string]any{"name": "pod-" + strconv.Itoa(gen), "uid": "uid-" + strconv.Itoa(gen)},
					"spec":     map[string]any{"nodeName": nodeName},
					"status": map[string]any{
						"phase":      podPhase,
						"conditions": []map[string]any{{"type": "Ready", "status": "True"}},
						"containerStatuses": []map[string]any{{
							"name": "worker", "ready": true, "containerID": "containerd://" + cid,
						}},
					},
				}},
			})

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/")},
				"status":   map[string]any{"conditions": []map[string]any{{"type": "Ready", "status": "True"}}},
			})

		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer k8sSrv.Close()

	k8sClient, err := NewK8sClient(K8sConfig{APIServer: k8sSrv.URL, Namespace: "anyagent"})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewManager(Options{
		K8s:                 k8sClient,
		ReadyTimeout:        2 * time.Second,
		PollInterval:        5 * time.Millisecond,
		HealthInterval:      15 * time.Millisecond,
		RecoveryBackoff:     5 * time.Millisecond,
		MaxRecoveryAttempts: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Unknown tenant returns explicit error.
	if err := mgr.RecoverTenant(context.Background(), "missing", ""); err == nil {
		t.Fatal("RecoverTenant(missing) = nil, want error")
	}

	buses := bus.NewManager()
	defer buses.Close()
	mgr.AttachManager(buses)
	_ = buses.Bus("health-t")

	waitGen := func(want uint64) Status {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if st, ok := mgr.Status("health-t"); ok && st.State == StateRunning && st.Generation >= want {
				return st
			}
			time.Sleep(10 * time.Millisecond)
		}
		st, _ := mgr.Status("health-t")
		t.Fatalf("timed out waiting for generation >= %d; got %+v", want, st)
		return Status{}
	}

	st1 := waitGen(1)
	if len(mgr.Statuses()) != 1 || mgr.Statuses()[0].TenantID != "health-t" {
		t.Fatalf("Statuses() = %+v, want [health-t]", mgr.Statuses())
	}

	// 1. Trigger detectSandboxLoss via containerID change while worker gRPC stays up.
	mu.Lock()
	cid = "cid-mutated"
	mu.Unlock()
	st2 := waitGen(2)
	if st2.RecoveryCount != 1 {
		t.Fatalf("after container replacement RecoveryCount = %d, want 1", st2.RecoveryCount)
	}

	// 2. Trigger detectSandboxLoss via pod Failed phase while worker gRPC stays up.
	mu.Lock()
	podPhase = "Failed"
	mu.Unlock()
	st3 := waitGen(3)
	if st3.RecoveryCount != 2 {
		t.Fatalf("after pod failure RecoveryCount = %d, want 2", st3.RecoveryCount)
	}

	// 3. Trigger detectSandboxLoss via node change while worker gRPC stays up.
	mu.Lock()
	nodeName = "node-shifted"
	mu.Unlock()
	st4 := waitGen(4)
	if st4.RecoveryCount != 3 || st4.Generation < st1.Generation+3 {
		t.Fatalf("after node change status = %+v", st4)
	}

	// 4. Manual RecoverTenant succeeds.
	recCtx, recCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer recCancel()
	if err := mgr.RecoverTenant(recCtx, "health-t", "manual test"); err != nil {
		t.Fatalf("RecoverTenant: %v", err)
	}
	if st, _ := mgr.Status("health-t"); st.Generation < 5 {
		t.Fatalf("after RecoverTenant generation = %d, want >= 5", st.Generation)
	}

	// 5. RecoverTenant with canceled context returns context error.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := mgr.RecoverTenant(canceledCtx, "health-t", "cancel test"); !errors.Is(err, context.Canceled) {
		t.Fatalf("RecoverTenant(canceled) = %v, want context.Canceled", err)
	}
}

func TestFlushOutboundNonRetryable502AndTransientRetry503(t *testing.T) {
	// Start a worker bus behind an HTTP proxy that can reject /Publish with
	// 403 (non-retryable PermissionDenied -> 502) or 503 (transient Unavailable -> retry -> 503).
	var publishMode atomic.Int32 // 0=ok, 1=403(non-retryable), 2=503(transient)
	var publishHits atomic.Int32

	wm := bus.NewManager()
	defer wm.Close()
	inner := bus.NewHTTPHandler(wm)
	ln, err := bus.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("bus.Listen: %v", err)
	}
	ws := bus.NewH2CServer(ln.Addr().String(), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/Publish") {
			publishHits.Add(1)
			switch publishMode.Load() {
			case 1:
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"code":"permission_denied","message":"policy rejected"}`))
				return
			case 2:
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"code":"unavailable","message":"transient backend down"}`))
				return
			}
		}
		inner.ServeHTTP(w, r)
	}))
	go func() {
		if err := ws.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("worker Serve: %v", err)
		}
	}()
	defer ws.Close()

	addr := ln.Addr().String()
	var (
		mu         sync.Mutex
		sbxExists  bool
		provisions atomic.Int32
	)
	k8sSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		const prefix = "/apis/agents.x-k8s.io/v1beta1/namespaces/anyagent/sandboxes"
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == prefix:
			var sbx sandboxCR
			_ = json.NewDecoder(r.Body).Decode(&sbx)
			sbxExists = true
			provisions.Add(1)
			sbx.Status = sandboxStatus{
				PodIPs:     []string{addr},
				NodeName:   "n1",
				Conditions: []condition{{Type: "Ready", Status: "True"}},
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(sbx)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, prefix+"/"):
			if !sbxExists {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(sandboxCR{
				Metadata: objectMeta{Name: strings.TrimPrefix(r.URL.Path, prefix+"/")},
				Status: sandboxStatus{
					PodIPs:     []string{addr},
					NodeName:   "n1",
					Conditions: []condition{{Type: "Ready", Status: "True"}},
				},
			})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, prefix+"/"):
			sbxExists = false
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/anyagent/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"metadata": map[string]any{"name": "pod-1", "uid": "uid-1"},
					"spec":     map[string]any{"nodeName": "n1"},
					"status": map[string]any{
						"phase":      "Running",
						"conditions": []map[string]any{{"type": "Ready", "status": "True"}},
						"containerStatuses": []map[string]any{{
							"name": "worker", "ready": true, "containerID": "containerd://cid-1",
						}},
					},
				}},
			})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": "n1"},
				"status":   map[string]any{"conditions": []map[string]any{{"type": "Ready", "status": "True"}}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer k8sSrv.Close()

	k8sClient, err := NewK8sClient(K8sConfig{APIServer: k8sSrv.URL, Namespace: "anyagent"})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewManager(Options{
		K8s:                 k8sClient,
		ReadyTimeout:        2 * time.Second,
		PollInterval:        5 * time.Millisecond,
		HealthInterval:      -1,
		RecoveryBackoff:     5 * time.Millisecond,
		MaxFrameRetries:     2,
		MaxRecoveryAttempts: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	buses := bus.NewManager()
	defer buses.Close()
	mgr.AttachManager(buses)
	tb := buses.Bus("err-t")

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if st, ok := mgr.Status("err-t"); ok && st.State == StateRunning {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st, _ := mgr.Status("err-t"); st.State != StateRunning {
		t.Fatalf("initial state = %+v, want running", st)
	}

	// 1. Non-retryable PermissionDenied returns 502 without triggering recovery.
	publishMode.Store(1)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, err = rpc.Call[struct{}, json.RawMessage](ctx, tb, rpc.EventSessionList, struct{}{})
	cancel()
	var se *rpc.StatusError
	if !errors.As(err, &se) || se.Status != http.StatusBadGateway {
		t.Fatalf("non-retryable publish err = %#v, want 502", err)
	}
	if got := provisions.Load(); got != 1 {
		t.Fatalf("provisions after non-retryable error = %d, want 1 (no recovery loop)", got)
	}

	// 2. Transient Unavailable retries via prepend + recovery up to MaxFrameRetries=2, then replies 503.
	publishHits.Store(0)
	publishMode.Store(2)
	ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
	_, err = rpc.Call[struct{}, json.RawMessage](ctx, tb, rpc.EventSessionList, struct{}{})
	cancel()
	if !errors.As(err, &se) || se.Status != http.StatusServiceUnavailable || !strings.Contains(se.Message, "sandbox outbound delivery failed") {
		t.Fatalf("transient publish after retries err = %#v, want 503 outbound delivery failed", err)
	}
	if got := publishHits.Load(); got != 2 {
		t.Fatalf("publish attempts = %d, want 2 (MaxFrameRetries)", got)
	}
}

func TestRemoteSubscribeFailureFailsBridgeInsteadOfRunning(t *testing.T) {
	ln, err := bus.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("bus.Listen: %v", err)
	}
	ws := bus.NewH2CServer(ln.Addr().String(), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"code":"permission_denied","message":"stream denied"}`))
	}))
	go func() {
		if err := ws.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("Serve: %v", err)
		}
	}()
	defer ws.Close()

	addr := ln.Addr().String()
	k8sSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "/sandboxes"):
			_ = json.NewEncoder(w).Encode(sandboxCR{
				Metadata: objectMeta{Name: SandboxName("sub-fail")},
				Status: sandboxStatus{
					PodIPs:     []string{addr},
					NodeName:   "n1",
					Conditions: []condition{{Type: "Ready", Status: "True"}},
				},
			})
		case r.URL.Path == "/api/v1/namespaces/anyagent/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"metadata": map[string]any{"name": "pod-1", "uid": "uid-1"},
					"spec":     map[string]any{"nodeName": "n1"},
					"status": map[string]any{
						"phase":      "Running",
						"conditions": []map[string]any{{"type": "Ready", "status": "True"}},
						"containerStatuses": []map[string]any{{
							"name": "worker", "ready": true, "containerID": "containerd://cid-1",
						}},
					},
				}},
			})
		case strings.HasPrefix(r.URL.Path, "/api/v1/nodes/"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": "n1"},
				"status":   map[string]any{"conditions": []map[string]any{{"type": "Ready", "status": "True"}}},
			})
		default:
			w.WriteHeader(http.StatusOK)
		}
	}))
	defer k8sSrv.Close()

	k8sClient, err := NewK8sClient(K8sConfig{APIServer: k8sSrv.URL, Namespace: "anyagent"})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewManager(Options{
		K8s:            k8sClient,
		ReadyTimeout:   2 * time.Second,
		PollInterval:   5 * time.Millisecond,
		HealthInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	buses := bus.NewManager()
	defer buses.Close()
	mgr.AttachManager(buses)

	failedCh := make(chan StateChanged, 2)
	tb := buses.Bus("sub-fail")
	if _, err := bus.Subscribe(context.Background(), tb, string(EventStateChanged), func(_ context.Context, e bus.Event[StateChanged]) error {
		if e.Payload.State == StateRunning {
			t.Errorf("bridge entered StateRunning despite remote subscribe failure")
		}
		if e.Payload.State == StateFailed {
			failedCh <- e.Payload
		}
		return nil
	}); err != nil {
		t.Fatalf("bus.Subscribe: %v", err)
	}

	select {
	case ev := <-failedCh:
		if !strings.Contains(ev.Reason, "permission denied") && !strings.Contains(ev.Reason, "subscribe remote") {
			t.Fatalf("StateFailed reason = %q, want remote permission/subscribe error", ev.Reason)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for bridge failure on remote stream error")
	}
}

func TestBootAndRestoreSandboxFailsWhenContainerIDMissing(t *testing.T) {
	k8sSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "/sandboxes"):
			_ = json.NewEncoder(w).Encode(sandboxCR{
				Metadata: objectMeta{Name: SandboxName("t-nocid")},
				Status: sandboxStatus{
					PodIPs:     []string{"127.0.0.1:9090"},
					NodeName:   "n1",
					Conditions: []condition{{Type: "Ready", Status: "True"}},
				},
			})
		case r.URL.Path == "/api/v1/namespaces/anyagent/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		case strings.HasPrefix(r.URL.Path, "/api/v1/nodes/"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": "n1"},
				"status":   map[string]any{"conditions": []map[string]any{{"type": "Ready", "status": "True"}}},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer k8sSrv.Close()

	k8sClient, err := NewK8sClient(K8sConfig{APIServer: k8sSrv.URL, Namespace: "anyagent"})
	if err != nil {
		t.Fatal(err)
	}
	restoreCalled := false
	mgr, err := NewManager(Options{
		K8s:            k8sClient,
		ReadyTimeout:   time.Second,
		PollInterval:   5 * time.Millisecond,
		HealthInterval: -1,
		Restorer: funcRestorer{
			restore: func(_ context.Context, _ RestoreTarget) error {
				restoreCalled = true
				return nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	b := bus.New()
	defer b.Close()
	br := newTenantBridge("t-nocid", b, 4, &mgr.metrics)
	defer br.cancel()

	_, err = mgr.bootAndRestoreSandbox(br, true, Status{Generation: 1}, 2)
	if err == nil || !strings.Contains(err.Error(), "missing containerID") {
		t.Fatalf("bootAndRestoreSandbox err = %v, want missing containerID", err)
	}
	if restoreCalled {
		t.Fatal("Restorer.Restore must not be called when ContainerID is missing")
	}
}

func TestManagerPostCloseAndBusReplacementGuardsAndQueueCompaction(t *testing.T) {
	k8sSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodDelete {
			w.WriteHeader(http.StatusOK)
			return
		}
		_, _ = w.Write([]byte(`{"apiVersion":"agents.x-k8s.io/v1beta1","kind":"Sandbox","metadata":{"name":"sbx","namespace":"anyagent"}}`))
	}))
	defer k8sSrv.Close()

	k8sClient, err := NewK8sClient(K8sConfig{APIServer: k8sSrv.URL, Namespace: "anyagent"})
	if err != nil {
		t.Fatal(err)
	}
	mgr, err := NewManager(Options{
		K8s:            k8sClient,
		ReadyTimeout:   5 * time.Second,
		PollInterval:   100 * time.Millisecond,
		HealthInterval: -1,
	})
	if err != nil {
		t.Fatal(err)
	}

	b1 := bus.New()
	defer b1.Close()
	b2 := bus.New()
	defer b2.Close()

	closedCh := make(chan StateChanged, 2)
	if _, err := bus.Subscribe(context.Background(), b1, string(EventStateChanged), func(_ context.Context, e bus.Event[StateChanged]) error {
		if e.Payload.State == StateClosed {
			closedCh <- e.Payload
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	mgr.AttachTenant("t-swap", b1)
	// Re-attaching a different bus for the same tenant must stop/replace the first bridge.
	mgr.AttachTenant("t-swap", b2)
	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected first bridge to close when replaced by a new bus")
	}

	if err := mgr.Close(); err != nil {
		t.Fatalf("mgr.Close: %v", err)
	}

	// Post-Close AttachTenant must be a no-op and leave mgr.Status empty.
	b3 := bus.New()
	defer b3.Close()
	detach := mgr.AttachTenant("t-after-close", b3)
	detach()
	if _, ok := mgr.Status("t-after-close"); ok {
		t.Fatal("AttachTenant after Close registered a bridge")
	}

	// Queue pop zeroes slots and compacts outQ to nil when drained.
	br := newTenantBridge("t-q", b3, 4, &mgr.metrics)
	br.enqueue(queuedFrame{typ: "config.loaded", correlationID: "c1", payload: json.RawMessage(`{}`)})
	item, ok := br.pop()
	if !ok || item.correlationID != "c1" {
		t.Fatalf("pop() = (%+v, %v), want c1", item, ok)
	}
	if br.outQ != nil {
		t.Fatalf("outQ after draining = %#v, want nil", br.outQ)
	}
	if _, ok := br.pop(); ok {
		t.Fatal("second pop on empty queue returned ok=true")
	}
}
