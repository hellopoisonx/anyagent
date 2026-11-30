package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "anyagent/pkg/ai/adapter/openai"
	"anyagent/pkg/bus"
	"anyagent/pkg/checkpoint"
	_ "anyagent/pkg/tools/meta"
	"anyagent/pkg/web"
	"anyagent/pkg/worker"
)

type fakeClusterSandbox struct {
	sbx       Sandbox
	reads     int
	workerSrv *http.Server
	workerMgr *bus.Manager
	host      string
	port      int
}

func TestTenantIsolatedGVisorSandboxBridgeAndCheckpointE2E(t *testing.T) {
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		msg, _ := json.Marshal([]map[string]any{{
			"type": "message", "id": "m1", "role": "assistant", "status": "completed",
			"content": []map[string]any{{"type": "output_text", "text": "isolated gvisor answer", "annotations": []any{}}},
		}})
		resp, _ := json.Marshal(map[string]any{
			"type": "response.completed",
			"response": map[string]any{
				"id": "r1", "object": "response", "created_at": 1,
				"status": "completed", "model": "gpt-test", "output": json.RawMessage(msg),
			},
		})
		_, _ = w.Write([]byte("data: " + string(resp) + "\n\n"))
	}))
	defer provider.Close()

	var (
		clusterMu sync.Mutex
		sandboxes = map[string]*fakeClusterSandbox{}
		deleted   []string
	)
	t.Cleanup(func() {
		clusterMu.Lock()
		defer clusterMu.Unlock()
		for _, item := range sandboxes {
			_ = item.workerSrv.Close()
			_ = item.workerMgr.Close()
		}
	})

	k8sAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		const prefix = "/apis/agents.x-k8s.io/v1beta1/namespaces/anyagent/sandboxes"
		switch {
		case r.Method == http.MethodPost && r.URL.Path == prefix:
			var sbx Sandbox
			if err := json.NewDecoder(r.Body).Decode(&sbx); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			tenantID := sbx.Metadata.Labels[LabelTenant]
			ln, err := bus.Listen("127.0.0.1:0")
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			tcpAddr := ln.Addr().(*net.TCPAddr)
			wSrv, wMgr := worker.NewHTTPServer(ln.Addr().String(), tenantID)
			go func() {
				if err := wSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
					t.Errorf("worker Serve: %v", err)
				}
			}()

			clusterMu.Lock()
			sandboxes[sbx.Metadata.Name] = &fakeClusterSandbox{
				sbx:       sbx,
				workerSrv: wSrv,
				workerMgr: wMgr,
				host:      tcpAddr.IP.String(),
				port:      tcpAddr.Port,
			}
			clusterMu.Unlock()

			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(sbx)

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, prefix+"/"):
			name := strings.TrimPrefix(r.URL.Path, prefix+"/")
			clusterMu.Lock()
			entry, ok := sandboxes[name]
			if !ok {
				clusterMu.Unlock()
				http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
				return
			}
			entry.reads++
			cur := entry.sbx
			// Simulate cold-start: first poll reports DependenciesNotReady, subsequent polls Ready=True.
			if entry.reads >= 2 {
				cur.Status = SandboxStatus{
					PodIPs:   []string{entry.host + ":" + strconv.Itoa(entry.port)},
					NodeName: "gvisor-node-1",
					Conditions: []Condition{
						{Type: "Ready", Status: "True", Reason: "SandboxReady"},
					},
				}
			} else {
				cur.Status = SandboxStatus{
					Conditions: []Condition{
						{Type: "Ready", Status: "False", Reason: "DependenciesNotReady"},
					},
				}
			}
			clusterMu.Unlock()
			_ = json.NewEncoder(w).Encode(cur)

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, prefix+"/"):
			name := strings.TrimPrefix(r.URL.Path, prefix+"/")
			clusterMu.Lock()
			if entry, ok := sandboxes[name]; ok {
				_ = entry.workerSrv.Close()
				_ = entry.workerMgr.Close()
				delete(sandboxes, name)
				deleted = append(deleted, name)
			}
			clusterMu.Unlock()
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/anyagent/pods":
			sel := r.URL.Query().Get("labelSelector")
			_, tenantID, _ := strings.Cut(sel, LabelTenant+"=")
			resp := map[string]any{
				"items": []map[string]any{{
					"status": map[string]any{
						"phase": "Running",
						"containerStatuses": []map[string]any{{
							"name":        "worker",
							"ready":       true,
							"containerID": "containerd://runsc-cid-" + tenantID,
						}},
					},
				}},
			}
			_ = json.NewEncoder(w).Encode(resp)

		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer k8sAPI.Close()

	// Note: in tests each dynamic worker listens on a random port, so rewrite
	// PodIPs[0] if it already carries ":port" via a tiny transport adapter, or
	// inspect how EndpointFor formats host:port.
	var (
		weedMu      sync.Mutex
		weedUploads = map[string]int{}
	)
	weed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		weedMu.Lock()
		weedUploads[r.URL.Path]++
		weedMu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer weed.Close()

	var (
		runscMu   sync.Mutex
		runscCmds [][]string
	)
	dumper := checkpoint.NewRunscDumper(checkpoint.RunscConfig{
		WorkDir: t.TempDir(),
		Runner: func(_ context.Context, _ string, args ...string) ([]byte, error) {
			var imgDir string
			for _, a := range args {
				if after, ok := strings.CutPrefix(a, "--image-path="); ok {
					imgDir = after
				}
			}
			if err := os.MkdirAll(imgDir, 0o755); err != nil {
				return nil, err
			}
			if err := os.WriteFile(filepath.Join(imgDir, "checkpoint.img"), []byte("gvisor-img"), 0o600); err != nil {
				return nil, err
			}
			runscMu.Lock()
			runscCmds = append(runscCmds, append([]string(nil), args...))
			runscMu.Unlock()
			return []byte("checkpointed"), nil
		},
	})
	uploader, err := checkpoint.NewSeaweedUploader(checkpoint.SeaweedConfig{FilerURL: weed.URL})
	if err != nil {
		t.Fatalf("NewSeaweedUploader: %v", err)
	}

	k8sClient, err := NewK8sClient(K8sConfig{
		APIServer:        k8sAPI.URL,
		Namespace:        "anyagent",
		BearerToken:      "test-sa-token",
		WorkerImage:      "anyagent:test",
		RuntimeClassName: GVisorRuntimeClass,
	})
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}
	sbxMgr, err := NewManager(Options{
		K8s:          k8sClient,
		ReadyTimeout: 5 * time.Second,
		PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer sbxMgr.Close()

	ckptSvc, err := checkpoint.NewService(checkpoint.Options{
		Dumper:   dumper,
		Uploader: uploader,
		Resolver: sbxMgr.ContainerID,
	})
	if err != nil {
		t.Fatalf("checkpoint.NewService: %v", err)
	}
	defer ckptSvc.Close()

	controlBuses := bus.NewManager()
	defer controlBuses.Close()
	sbxMgr.AttachManager(controlBuses)
	ckptSvc.AttachManager(controlBuses)

	storedCh := make(chan checkpoint.Stored, 8)
	controlBuses.OnTenant(func(_ string, b *bus.Bus) {
		bus.Subscribe(b, string(checkpoint.EventStored), func(_ context.Context, e bus.Event[checkpoint.Stored]) error {
			storedCh <- e.Payload
			return nil
		})
	})

	httpSrv := httptest.NewServer(web.New(controlBuses).Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 10 * time.Second}

	// Create session for tenant "umbrella" -> cold-starts gVisor k8s Sandbox.
	createResp, err := client.Post(httpSrv.URL+"/api/agents", "application/json", strings.NewReader(
		`{"tenantID":"umbrella","adapter":"openai","model":"gpt-test","apiKey":"k","baseURL":"`+provider.URL+`"}`))
	if err != nil {
		t.Fatalf("POST /api/agents: %v", err)
	}
	if createResp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(createResp.Body)
		t.Fatalf("POST /api/agents status = %d, body = %s", createResp.StatusCode, body)
	}
	var created struct {
		ID       string `json:"id"`
		TenantID string `json:"tenantID"`
	}
	_ = json.NewDecoder(createResp.Body).Decode(&created)
	createResp.Body.Close()

	// Verify k8s Sandbox CR spec uses runtimeClassName: gvisor.
	sbxName := SandboxName("umbrella")
	clusterMu.Lock()
	provisioned, exists := sandboxes[sbxName]
	clusterMu.Unlock()
	if !exists {
		t.Fatalf("Sandbox CR %q not created", sbxName)
	}
	if provisioned.sbx.APIVersion != AgentSandboxAPIVersion || provisioned.sbx.Kind != AgentSandboxKind {
		t.Errorf("Sandbox GVK = %s/%s", provisioned.sbx.APIVersion, provisioned.sbx.Kind)
	}
	if got := provisioned.sbx.Spec.PodTemplate.Spec.RuntimeClassName; got != "gvisor" {
		t.Fatalf("Sandbox runtimeClassName = %q, want gvisor", got)
	}

	// Run one full SSE turn cycle over pkg/web -> bus bridge -> remote gVisor worker.
	runResp, err := client.Post(httpSrv.URL+"/api/agents/"+created.ID+"/runs", "application/json",
		strings.NewReader(`{"input":"hello gvisor"}`))
	if err != nil {
		t.Fatalf("POST /runs: %v", err)
	}
	rawSSE, _ := io.ReadAll(runResp.Body)
	runResp.Body.Close()
	if !strings.Contains(string(rawSSE), `"isolated gvisor answer"`) {
		t.Fatalf("SSE output missing answer:\n%s", rawSSE)
	}

	// Context updates inside the remote sandbox must have triggered async runsc checkpoint + SeaweedFS upload.
	select {
	case st := <-storedCh:
		if st.ContainerID != "runsc-cid-umbrella" {
			t.Errorf("stored ContainerID = %q, want runsc-cid-umbrella", st.ContainerID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for background checkpoint upload to SeaweedFS")
	}

	runscMu.Lock()
	if len(runscCmds) == 0 || !slices.Contains(runscCmds[0], "--exclude-committed-zero-pages") {
		t.Errorf("runsc commands = %v, want --exclude-committed-zero-pages", runscCmds)
	}
	runscMu.Unlock()

	weedMu.Lock()
	latestCount := weedUploads["/checkpoints/umbrella/"+created.ID+"/latest.json"]
	weedMu.Unlock()
	if latestCount == 0 {
		t.Error("SeaweedFS did not receive latest.json")
	}

	// Deleting the tenant's last session closes the tenant bus and deletes the k8s Sandbox CR.
	delReq, _ := http.NewRequest(http.MethodDelete, httpSrv.URL+"/api/agents/"+created.ID, nil)
	delResp, err := client.Do(delReq)
	if err != nil || delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE agent = %v, %v", delResp, err)
	}
	delResp.Body.Close()

	clusterMu.Lock()
	wasDeleted := slices.Contains(deleted, sbxName)
	clusterMu.Unlock()
	if !wasDeleted {
		t.Errorf("Sandbox CR %q was not deleted on CloseTenant; deleted=%v", sbxName, deleted)
	}
}

func TestSandboxWarmPoolClaimE2E(t *testing.T) {
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		msg, _ := json.Marshal([]map[string]any{{
			"type": "message", "id": "m1", "role": "assistant", "status": "completed",
			"content": []map[string]any{{"type": "output_text", "text": "warm pool gvisor answer", "annotations": []any{}}},
		}})
		resp, _ := json.Marshal(map[string]any{
			"type": "response.completed",
			"response": map[string]any{
				"id": "r1", "object": "response", "created_at": 1,
				"status": "completed", "model": "gpt-test", "output": json.RawMessage(msg),
			},
		})
		_, _ = w.Write([]byte("data: " + string(resp) + "\n\n"))
	}))
	defer provider.Close()

	// Pre-warm one unbound worker Pod before any tenant arrives (simulating SandboxWarmPool).
	warmLn, err := bus.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("bus.Listen: %v", err)
	}
	warmTCP := warmLn.Addr().(*net.TCPAddr)
	warmSrv, warmMgr := worker.NewHTTPServer(warmLn.Addr().String(), "")
	go func() {
		if err := warmSrv.Serve(warmLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("warm worker Serve: %v", err)
		}
	}()
	defer func() {
		_ = warmSrv.Close()
		_ = warmMgr.Close()
	}()

	const warmSandboxName = "anyagent-warm-pool-abc12"
	var (
		mu          sync.Mutex
		claims      = map[string]SandboxClaim{}
		deleted     []string
		warmAdopted int
	)

	k8sAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		const claimsPrefix = "/apis/extensions.agents.x-k8s.io/v1beta1/namespaces/anyagent/sandboxclaims"
		switch {
		case r.Method == http.MethodPost && r.URL.Path == claimsPrefix:
			var reqBody map[string]any
			rawBody, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(rawBody, &reqBody)
			if spec, _ := reqBody["spec"].(map[string]any); spec != nil {
				if _, hasEnv := spec["env"]; hasEnv {
					t.Errorf("SandboxClaim must not set spec.env (forces cold start): %s", rawBody)
				}
			}
			var claim SandboxClaim
			if err := json.Unmarshal(rawBody, &claim); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			warmAdopted++
			claim.Status = SandboxClaimStatus{
				Conditions: []Condition{{Type: "Ready", Status: "True", Reason: "SandboxReady"}},
				Sandbox: SandboxClaimSandboxStatus{
					Name:   warmSandboxName,
					PodIPs: []string{warmTCP.IP.String() + ":" + strconv.Itoa(warmTCP.Port)},
				},
			}
			claims[claim.Metadata.Name] = claim
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(claim)

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, claimsPrefix+"/"):
			name := strings.TrimPrefix(r.URL.Path, claimsPrefix+"/")
			mu.Lock()
			claim, ok := claims[name]
			mu.Unlock()
			if !ok {
				http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(claim)

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, claimsPrefix+"/"):
			name := strings.TrimPrefix(r.URL.Path, claimsPrefix+"/")
			mu.Lock()
			delete(claims, name)
			deleted = append(deleted, name)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/anyagent/pods/"+warmSandboxName:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": map[string]any{
					"phase": "Running",
					"containerStatuses": []map[string]any{{
						"name":        "worker",
						"ready":       true,
						"containerID": "containerd://runsc-warm-" + warmSandboxName,
					}},
				},
			})

		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer k8sAPI.Close()

	k8sClient, err := NewK8sClient(K8sConfig{
		APIServer:    k8sAPI.URL,
		Namespace:    "anyagent",
		BearerToken:  "test-sa-token",
		WarmPoolName: "anyagent-warm-pool",
	})
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}
	sbxMgr, err := NewManager(Options{
		K8s:          k8sClient,
		ReadyTimeout: 5 * time.Second,
		PollInterval: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer sbxMgr.Close()

	controlBuses := bus.NewManager()
	defer controlBuses.Close()
	sbxMgr.AttachManager(controlBuses)

	httpSrv := httptest.NewServer(web.New(controlBuses).Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 10 * time.Second}

	createResp, err := client.Post(httpSrv.URL+"/api/agents", "application/json", strings.NewReader(
		`{"tenantID":"umbrella","adapter":"openai","model":"gpt-test","apiKey":"k","baseURL":"`+provider.URL+`"}`))
	if err != nil || createResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/agents = %v, %v", createResp, err)
	}
	var created struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(createResp.Body).Decode(&created)
	createResp.Body.Close()

	claimName := SandboxName("umbrella")
	mu.Lock()
	claim, ok := claims[claimName]
	adoptedCount := warmAdopted
	mu.Unlock()
	if !ok || adoptedCount != 1 {
		t.Fatalf("claim exists=%v adoptedCount=%d, want true & 1", ok, adoptedCount)
	}
	if claim.Spec.WarmPoolRef.Name != "anyagent-warm-pool" {
		t.Errorf("WarmPoolRef.Name = %q, want anyagent-warm-pool", claim.Spec.WarmPoolRef.Name)
	}
	if got := claim.Spec.AdditionalPodMetadata.Labels[LabelSafeTenant]; got != "umbrella" {
		t.Errorf("AdditionalPodMetadata label %s = %q, want umbrella", LabelSafeTenant, got)
	}

	runResp, err := client.Post(httpSrv.URL+"/api/agents/"+created.ID+"/runs", "application/json",
		strings.NewReader(`{"input":"hello warm pool"}`))
	if err != nil {
		t.Fatalf("POST /runs: %v", err)
	}
	rawSSE, _ := io.ReadAll(runResp.Body)
	runResp.Body.Close()
	if !strings.Contains(string(rawSSE), `"warm pool gvisor answer"`) {
		t.Fatalf("SSE output missing warm pool answer:\n%s", rawSSE)
	}

	// Warm-pool pod latched to "umbrella" must reject another tenant.
	dialCtx, dialCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer dialCancel()
	if _, err := bus.DialTenant(dialCtx, "http://"+warmLn.Addr().String(), "intruder"); err == nil {
		t.Fatal("DialTenant(intruder) succeeded on warm-pool pod latched to umbrella")
	}

	// ContainerID resolves via SandboxClaim.Status.Sandbox.Name -> Pod GET.
	cid, err := sbxMgr.ContainerID(context.Background(), "umbrella", created.ID)
	if err != nil || cid != "runsc-warm-"+warmSandboxName {
		t.Fatalf("ContainerID = (%q, %v), want runsc-warm-%s", cid, err, warmSandboxName)
	}

	// Deleting the tenant's last session deletes the SandboxClaim (releasing Sandbox & triggering pool replenish).
	delReq, _ := http.NewRequest(http.MethodDelete, httpSrv.URL+"/api/agents/"+created.ID, nil)
	delResp, err := client.Do(delReq)
	if err != nil || delResp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE agent = %v, %v", delResp, err)
	}
	delResp.Body.Close()

	mu.Lock()
	wasDeleted := slices.Contains(deleted, claimName)
	mu.Unlock()
	if !wasDeleted {
		t.Errorf("SandboxClaim %q was not deleted on CloseTenant; deleted=%v", claimName, deleted)
	}
}

func TestNodeCrashRecoveryPullFromSeaweedAndStateManagementE2E(t *testing.T) {
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		msg, _ := json.Marshal([]map[string]any{{
			"type": "message", "id": "m1", "role": "assistant", "status": "completed",
			"content": []map[string]any{{"type": "output_text", "text": "post-recovery answer", "annotations": []any{}}},
		}})
		resp, _ := json.Marshal(map[string]any{
			"type": "response.completed",
			"response": map[string]any{
				"id": "r1", "object": "response", "created_at": 1,
				"status": "completed", "model": "gpt-test", "output": json.RawMessage(msg),
			},
		})
		_, _ = w.Write([]byte("data: " + string(resp) + "\n\n"))
	}))
	defer provider.Close()

	type clusterEntry struct {
		sbx       Sandbox
		podName   string
		nodeName  string
		cid       string
		workerSrv *http.Server
		workerMgr *bus.Manager
		addr      string
		nodeDown  bool
	}

	var (
		clusterMu  sync.Mutex
		sandboxes  = map[string]*clusterEntry{}
		nodesDown  = map[string]bool{}
		generation int
	)
	t.Cleanup(func() {
		clusterMu.Lock()
		defer clusterMu.Unlock()
		for _, e := range sandboxes {
			_ = e.workerSrv.Close()
			_ = e.workerMgr.Close()
		}
	})

	k8sAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		const sbxPrefix = "/apis/agents.x-k8s.io/v1beta1/namespaces/anyagent/sandboxes"
		switch {
		case r.Method == http.MethodPost && r.URL.Path == sbxPrefix:
			var sbx Sandbox
			if err := json.NewDecoder(r.Body).Decode(&sbx); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			tenantID := sbx.Metadata.Labels[LabelTenant]
			ln, err := bus.Listen("127.0.0.1:0")
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			wSrv, wMgr := worker.NewHTTPServer(ln.Addr().String(), tenantID)
			go func() {
				if err := wSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
					t.Errorf("worker Serve: %v", err)
				}
			}()

			clusterMu.Lock()
			generation++
			gen := generation
			nodeName := "node-" + strconv.Itoa(gen)
			podName := sbx.Metadata.Name + "-pod-" + strconv.Itoa(gen)
			cid := "runsc-" + nodeName + "-cid"
			sandboxes[sbx.Metadata.Name] = &clusterEntry{
				sbx:       sbx,
				podName:   podName,
				nodeName:  nodeName,
				cid:       cid,
				workerSrv: wSrv,
				workerMgr: wMgr,
				addr:      ln.Addr().String(),
			}
			clusterMu.Unlock()

			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(sbx)

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, sbxPrefix+"/"):
			name := strings.TrimPrefix(r.URL.Path, sbxPrefix+"/")
			clusterMu.Lock()
			entry, ok := sandboxes[name]
			if !ok {
				clusterMu.Unlock()
				http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
				return
			}
			cur := entry.sbx
			condStatus := "True"
			condReason := "SandboxReady"
			if entry.nodeDown {
				condStatus = "False"
				condReason = "NodeLost"
			}
			cur.Status = SandboxStatus{
				PodIPs:     []string{entry.addr},
				NodeName:   entry.nodeName,
				Conditions: []Condition{{Type: "Ready", Status: condStatus, Reason: condReason}},
			}
			clusterMu.Unlock()
			_ = json.NewEncoder(w).Encode(cur)

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, sbxPrefix+"/"):
			name := strings.TrimPrefix(r.URL.Path, sbxPrefix+"/")
			clusterMu.Lock()
			if entry, ok := sandboxes[name]; ok {
				_ = entry.workerSrv.Close()
				_ = entry.workerMgr.Close()
				delete(sandboxes, name)
			}
			clusterMu.Unlock()
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/anyagent/pods":
			sel := r.URL.Query().Get("labelSelector")
			_, tenantID, _ := strings.Cut(sel, LabelTenant+"=")
			name := SandboxName(tenantID)
			clusterMu.Lock()
			entry, ok := sandboxes[name]
			clusterMu.Unlock()
			if !ok {
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
				return
			}
			phase := "Running"
			reason := ""
			ready := "True"
			if entry.nodeDown {
				phase = "Unknown"
				reason = "NodeLost"
				ready = "False"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"metadata": map[string]any{"name": entry.podName},
					"spec":     map[string]any{"nodeName": entry.nodeName},
					"status": map[string]any{
						"phase":      phase,
						"reason":     reason,
						"conditions": []map[string]any{{"type": "Ready", "status": ready, "reason": reason}},
						"containerStatuses": []map[string]any{{
							"name":        "worker",
							"ready":       !entry.nodeDown,
							"containerID": "containerd://" + entry.cid,
						}},
					},
				}},
			})

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/"):
			nodeName := strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/")
			clusterMu.Lock()
			down := nodesDown[nodeName]
			clusterMu.Unlock()
			status := "True"
			if down {
				status = "Unknown"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": map[string]any{
					"conditions": []map[string]any{{"type": "Ready", "status": status}},
				},
			})

		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer k8sAPI.Close()

	var (
		weedMu  sync.Mutex
		objects = map[string][]byte{}
	)
	weed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			data, _ := io.ReadAll(r.Body)
			weedMu.Lock()
			objects[r.URL.Path] = data
			weedMu.Unlock()
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet:
			weedMu.Lock()
			data, ok := objects[r.URL.Path]
			weedMu.Unlock()
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			_, _ = w.Write(data)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer weed.Close()

	var (
		runscMu     sync.Mutex
		restoreCIDs []string
		restoreData []string
	)
	runscCfg := checkpoint.RunscConfig{
		WorkDir: t.TempDir(),
		Runner: func(_ context.Context, _ string, args ...string) ([]byte, error) {
			var imgDir string
			for _, a := range args {
				if after, ok := strings.CutPrefix(a, "--image-path="); ok {
					imgDir = after
				}
			}
			if slices.Contains(args, "checkpoint") {
				if err := os.MkdirAll(imgDir, 0o755); err != nil {
					return nil, err
				}
				if err := os.WriteFile(filepath.Join(imgDir, "checkpoint.img"), []byte("phoenix-exec-scene"), 0o600); err != nil {
					return nil, err
				}
				return []byte("dumped"), nil
			}
			if slices.Contains(args, "restore") {
				raw, err := os.ReadFile(filepath.Join(imgDir, "checkpoint.img"))
				if err != nil {
					return nil, err
				}
				runscMu.Lock()
				restoreCIDs = append(restoreCIDs, args[len(args)-1])
				restoreData = append(restoreData, string(raw))
				runscMu.Unlock()
				return []byte("restored"), nil
			}
			return nil, errors.New("unexpected runsc subcommand")
		},
	}

	seaweedStore, err := checkpoint.NewSeaweedUploader(checkpoint.SeaweedConfig{
		FilerURL: weed.URL,
		WorkDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewSeaweedUploader: %v", err)
	}
	k8sClient, err := NewK8sClient(K8sConfig{
		APIServer:   k8sAPI.URL,
		Namespace:   "anyagent",
		BearerToken: "token",
	})
	if err != nil {
		t.Fatalf("NewK8sClient: %v", err)
	}

	ckptSvc, err := checkpoint.NewService(checkpoint.Options{
		Dumper:     checkpoint.NewRunscDumper(runscCfg),
		Uploader:   seaweedStore,
		Downloader: seaweedStore,
		Restorer:   checkpoint.NewRunscRestorer(runscCfg),
		Resolver: func(ctx context.Context, tenantID, _ string) (string, error) {
			return k8sClient.ResolveContainerID(ctx, tenantID)
		},
	})
	if err != nil {
		t.Fatalf("checkpoint.NewService: %v", err)
	}
	defer ckptSvc.Close()

	sbxMgr, err := NewManager(Options{
		K8s:            k8sClient,
		ReadyTimeout:   5 * time.Second,
		PollInterval:   10 * time.Millisecond,
		HealthInterval: 25 * time.Millisecond,
		Restore: func(ctx context.Context, target RestoreTarget) error {
			_, _, err := ckptSvc.RestoreLatest(ctx, target.TenantID, "", target.ContainerID)
			return err
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer sbxMgr.Close()

	buses := bus.NewManager()
	defer buses.Close()

	var (
		evMu      sync.Mutex
		states    []State
		storedCh  = make(chan checkpoint.Stored, 8)
		restoreCh = make(chan checkpoint.Restored, 4)
	)
	buses.OnTenant(func(_ string, b *bus.Bus) {
		bus.Subscribe(b, string(EventStateChanged), func(_ context.Context, e bus.Event[StateChanged]) error {
			evMu.Lock()
			states = append(states, e.Payload.State)
			evMu.Unlock()
			return nil
		})
		bus.Subscribe(b, string(checkpoint.EventStored), func(_ context.Context, e bus.Event[checkpoint.Stored]) error {
			storedCh <- e.Payload
			return nil
		})
		bus.Subscribe(b, string(checkpoint.EventRestored), func(_ context.Context, e bus.Event[checkpoint.Restored]) error {
			restoreCh <- e.Payload
			return nil
		})
	})
	sbxMgr.AttachManager(buses)
	ckptSvc.AttachManager(buses)
	httpSrv := httptest.NewServer(web.New(buses).Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 10 * time.Second}

	// 1. Create session on node-1 and trigger checkpoint upload to SeaweedFS.
	createResp, err := client.Post(httpSrv.URL+"/api/agents", "application/json", strings.NewReader(
		`{"tenantID":"phoenix","adapter":"openai","model":"gpt-test","apiKey":"k","baseURL":"`+provider.URL+`"}`))
	if err != nil || createResp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/agents = %v, %v", createResp, err)
	}
	createResp.Body.Close()

	select {
	case st := <-storedCh:
		if st.ContainerID != "runsc-node-1-cid" {
			t.Fatalf("initial stored ContainerID = %q, want runsc-node-1-cid", st.ContainerID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for checkpoint stored on SeaweedFS")
	}

	st1, ok := sbxMgr.Status("phoenix")
	if !ok || st1.State != StateRunning || st1.NodeName != "node-1" || st1.Generation != 1 {
		t.Fatalf("initial sandbox status = (%+v, %v)", st1, ok)
	}

	// 2. Simulate node-1 crash: mark node-1 NotReady + Pod NodeLost + kill worker-1.
	sbxName := SandboxName("phoenix")
	clusterMu.Lock()
	entry := sandboxes[sbxName]
	entry.nodeDown = true
	nodesDown["node-1"] = true
	_ = entry.workerSrv.Close()
	_ = entry.workerMgr.Close()
	clusterMu.Unlock()

	// 3. Wait for checkpoint.restored emitted once node-2 pod is provisioned & restored.
	select {
	case res := <-restoreCh:
		if res.ContainerID != "runsc-node-2-cid" {
			t.Errorf("restored ContainerID = %q, want runsc-node-2-cid", res.ContainerID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for SeaweedFS checkpoint restore after node-1 crash")
	}

	// 4. Verify sandbox state converged to StateRunning on node-2 at Generation=2.
	deadline := time.Now().Add(5 * time.Second)
	var st2 Status
	for time.Now().Before(deadline) {
		st2, _ = sbxMgr.Status("phoenix")
		if st2.State == StateRunning && st2.Generation == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if st2.State != StateRunning || st2.Generation != 2 || st2.RecoveryCount != 1 || st2.NodeName != "node-2" || st2.ContainerID != "runsc-node-2-cid" {
		t.Fatalf("post-recovery sandbox status = %+v", st2)
	}

	// Verify runsc restore received the exact checkpoint image pulled from SeaweedFS.
	runscMu.Lock()
	if len(restoreCIDs) != 1 || restoreCIDs[0] != "runsc-node-2-cid" || restoreData[0] != "phoenix-exec-scene" {
		t.Fatalf("runsc restore calls = (%v, %v)", restoreCIDs, restoreData)
	}
	runscMu.Unlock()

	// Verify state machine observed booting -> running -> node_lost -> restoring -> running.
	evMu.Lock()
	gotStates := append([]State(nil), states...)
	evMu.Unlock()
	wantSeq := []State{StateBooting, StateRunning, StateNodeLost, StateRestoring, StateRunning}
	if len(gotStates) < len(wantSeq) {
		t.Fatalf("state history = %v, want %v", gotStates, wantSeq)
	}
	for i, w := range wantSeq {
		if gotStates[i] != w {
			t.Fatalf("state history = %v, want prefix %v", gotStates, wantSeq)
		}
	}

	// 5. Verify control-plane traffic continues working seamlessly on restored node-2 worker.
	create2, err := client.Post(httpSrv.URL+"/api/agents", "application/json", strings.NewReader(
		`{"tenantID":"phoenix","adapter":"openai","model":"gpt-test","apiKey":"k","baseURL":"`+provider.URL+`"}`))
	if err != nil || create2.StatusCode != http.StatusCreated {
		t.Fatalf("post-recovery POST /api/agents = %v, %v", create2, err)
	}
	var c2 struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(create2.Body).Decode(&c2)
	create2.Body.Close()

	runResp, err := client.Post(httpSrv.URL+"/api/agents/"+c2.ID+"/runs", "application/json",
		strings.NewReader(`{"input":"hello after node crash"}`))
	if err != nil {
		t.Fatalf("post-recovery POST /runs: %v", err)
	}
	rawSSE, _ := io.ReadAll(runResp.Body)
	runResp.Body.Close()
	if !strings.Contains(string(rawSSE), `"post-recovery answer"`) {
		t.Fatalf("post-recovery SSE missing answer:\n%s", rawSSE)
	}
}
