package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"

	_ "anyagent/pkg/ai/adapter/openai"
	"anyagent/pkg/ai/aitest"
	"anyagent/pkg/bus"
	"anyagent/pkg/checkpoint"
	"anyagent/pkg/checkpoint/nodeagent"
	_ "anyagent/pkg/resource/builtin"
	_ "anyagent/pkg/tools/meta"
	"anyagent/pkg/web"
	"anyagent/pkg/worker"
)

func TestMultiNodeAgentRecoveryWithWorkspaceAndRootfsE2E(t *testing.T) {
	provider := aitest.NewStaticServer(t, "node2-live-answer")

	var (
		weedMu   sync.Mutex
		weedObjs = map[string][]byte{}
	)
	weed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			b, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			weedMu.Lock()
			weedObjs[r.URL.Path] = b
			weedMu.Unlock()
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet:
			weedMu.Lock()
			b, ok := weedObjs[r.URL.Path]
			weedMu.Unlock()
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			_, _ = w.Write(b)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	defer weed.Close()

	type simNode struct {
		name       string
		podsDir    string
		bundleRoot string
		stageRoot  string
		srv        *httptest.Server
		mu         sync.Mutex
		runscCalls [][]string
	}
	makeNode := func(name string) *simNode {
		n := &simNode{
			name:       name,
			podsDir:    t.TempDir(),
			bundleRoot: t.TempDir(),
			stageRoot:  t.TempDir(),
		}
		store, err := checkpoint.NewSeaweedStore(checkpoint.SeaweedConfig{
			FilerURL: weed.URL,
			Prefix:   "/checkpoints",
			WorkDir:  t.TempDir(),
		})
		if err != nil {
			t.Fatal(err)
		}
		runscCfg := checkpoint.RunscConfig{
			Binary:          "runsc",
			RootArgs:        []string{"--root=/run/containerd/runsc/k8s.io"},
			WorkDir:         t.TempDir(),
			BundleRoot:      n.bundleRoot,
			ReplaceExisting: true,
			Runner: func(_ context.Context, _ string, args ...string) ([]byte, error) {
				n.mu.Lock()
				n.runscCalls = append(n.runscCalls, append([]string(nil), args...))
				n.mu.Unlock()
				if slices.Contains(args, "checkpoint") {
					for _, a := range args {
						if imgDir, ok := strings.CutPrefix(a, "--image-path="); ok {
							_ = os.MkdirAll(imgDir, 0o755)
							_ = os.WriteFile(filepath.Join(imgDir, "checkpoint.img"), []byte("gvisor-"+name), 0o600)
						}
					}
				}
				return []byte("ok"), nil
			},
		}
		ag, err := nodeagent.NewServer(nodeagent.Config{
			LocalBackendConfig: checkpoint.LocalBackendConfig{
				Dumper:         checkpoint.NewRunscDumper(runscCfg),
				Restorer:       checkpoint.NewRunscRestorer(runscCfg),
				Store:          store,
				KubeletPodsDir: n.podsDir,
				BundleRoot:     n.bundleRoot,
				StageRoot:      n.stageRoot,
			},
			AuthToken: "test-node-token",
		})
		if err != nil {
			t.Fatal(err)
		}
		n.srv = httptest.NewServer(ag.Handler())
		t.Cleanup(n.srv.Close)
		return n
	}

	node1 := makeNode("node-1")
	node2 := makeNode("node-2")
	nodes := map[string]*simNode{"node-1": node1, "node-2": node2}

	type clusterEntry struct {
		sbx       sandboxCR
		podName   string
		podUID    string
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
			var sbx sandboxCR
			if err := json.NewDecoder(r.Body).Decode(&sbx); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			tenantID := sbx.Metadata.Labels[labelTenant]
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
			podUID := "pod-uid-" + strconv.Itoa(gen)
			cid := "cid-" + nodeName

			n := nodes[nodeName]
			wsDir := filepath.Join(n.podsDir, podUID, "volumes", "kubernetes.io~empty-dir", "workspace")
			_ = os.MkdirAll(wsDir, 0o755)
			bundleDir := filepath.Join(n.bundleRoot, cid)
			_ = os.MkdirAll(bundleDir, 0o755)
			_ = os.WriteFile(filepath.Join(bundleDir, "config.json"), []byte(`{"ociVersion":"1.0.2"}`), 0o600)
			if gen == 1 {
				_ = os.WriteFile(filepath.Join(wsDir, "hello.txt"), []byte("from-node-1"), 0o644)
				_ = os.Symlink("hello.txt", filepath.Join(wsDir, "link.txt"))
			} else {
				_ = os.WriteFile(filepath.Join(wsDir, "stale.tmp"), []byte("stale"), 0o644)
			}

			sandboxes[sbx.Metadata.Name] = &clusterEntry{
				sbx:       sbx,
				podName:   podName,
				podUID:    podUID,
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
			cur.Status = sandboxStatus{
				PodIPs:     []string{entry.addr},
				NodeName:   entry.nodeName,
				Conditions: []condition{{Type: "Ready", Status: condStatus, Reason: condReason}},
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
			if sel == nodeAgentLabelSelector {
				fieldSel := r.URL.Query().Get("fieldSelector")
				_, nodeName, _ := strings.Cut(fieldSel, "spec.nodeName=")
				n, ok := nodes[nodeName]
				if !ok {
					_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
					return
				}
				u, _ := url.Parse(n.srv.URL)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"items": []map[string]any{{
						"metadata": map[string]any{"name": "node-agent-" + nodeName},
						"spec":     map[string]any{"nodeName": nodeName},
						"status":   map[string]any{"phase": "Running", "podIP": u.Host},
					}},
				})
				return
			}
			_, tenantID, _ := strings.Cut(sel, labelTenant+"=")
			name := SandboxName(tenantID)
			clusterMu.Lock()
			entryPtr, ok := sandboxes[name]
			var entry clusterEntry
			if ok {
				entry = *entryPtr
			}
			clusterMu.Unlock()
			if !ok {
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
				return
			}
			phase, reason, ready := "Running", "", true
			if entry.nodeDown {
				phase, reason, ready = "Unknown", "NodeLost", false
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"metadata": map[string]any{"name": entry.podName, "uid": entry.podUID},
					"spec":     map[string]any{"nodeName": entry.nodeName},
					"status": map[string]any{
						"phase":      phase,
						"reason":     reason,
						"conditions": []map[string]any{{"type": "Ready", "status": map[bool]string{true: "True", false: "False"}[ready]}},
						"containerStatuses": []map[string]any{{
							"name":        "worker",
							"ready":       ready,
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
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": nodeName},
				"status": map[string]any{
					"conditions": []map[string]any{{"type": "Ready", "status": map[bool]string{true: "False", false: "True"}[down]}},
				},
			})

		default:
			http.Error(w, "unexpected route "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer k8sAPI.Close()

	k8sClient, err := NewK8sClient(K8sConfig{APIServer: k8sAPI.URL, Namespace: "anyagent", WorkerPort: 9090})
	if err != nil {
		t.Fatal(err)
	}
	nodeClient, err := nodeagent.NewClient(nodeagent.ClientConfig{
		EndpointResolver: func(ctx context.Context, nodeName string) (string, error) {
			return k8sClient.ResolveNodeAgentEndpoint(ctx, nodeName, 9091)
		},
		AuthToken: "test-node-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	ckptSvc, err := checkpoint.NewService(checkpoint.Options{
		Backend: nodeClient,
		TargetResolver: func(ctx context.Context, tenantID, agentID string) (checkpoint.Target, error) {
			snap, err := k8sClient.InspectSandbox(ctx, tenantID)
			if err != nil {
				return checkpoint.Target{}, err
			}
			return checkpoint.Target{
				TenantID:    tenantID,
				AgentID:     agentID,
				ContainerID: snap.ContainerID,
				NodeName:    snap.NodeName,
				PodName:     snap.PodName,
				PodUID:      snap.PodUID,
			}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ckptSvc.Close()

	sbxMgr, err := NewManager(Options{
		K8s:            k8sClient,
		ReadyTimeout:   5 * time.Second,
		PollInterval:   10 * time.Millisecond,
		HealthInterval: 20 * time.Millisecond,
		Restorer: funcRestorer{
			restore: func(ctx context.Context, target RestoreTarget) error {
				_, _, err := ckptSvc.RestoreTarget(ctx, checkpoint.Target{
					TenantID:    target.TenantID,
					NodeName:    target.NodeName,
					PodName:     target.PodName,
					PodUID:      target.PodUID,
					ContainerID: target.ContainerID,
				})
				return err
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sbxMgr.Close()

	buses := bus.NewManager()
	defer buses.Close()
	storedCh := make(chan checkpoint.Stored, 8)
	restoreCh := make(chan checkpoint.Restored, 4)
	buses.OnTenant(func(_ string, b *bus.Bus) {
		if _, err := bus.Subscribe(context.Background(), b, string(checkpoint.EventStored), func(_ context.Context, e bus.Event[checkpoint.Stored]) error {
			storedCh <- e.Payload
			return nil
		}); err != nil {
			t.Errorf("bus.Subscribe EventStored: %v", err)
		}
		if _, err := bus.Subscribe(context.Background(), b, string(checkpoint.EventRestored), func(_ context.Context, e bus.Event[checkpoint.Restored]) error {
			restoreCh <- e.Payload
			return nil
		}); err != nil {
			t.Errorf("bus.Subscribe EventRestored: %v", err)
		}
	})
	sbxMgr.AttachManager(buses)
	ckptSvc.AttachManager(buses)

	httpSrv := httptest.NewServer(web.New(buses, web.WithInsecureNoAuth()).Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 10 * time.Second}

	resp, err := client.Post(httpSrv.URL+"/api/agents", "application/json", strings.NewReader(
		`{"tenantID":"atlas","adapter":"openai","model":"gpt-test","apiKey":"k","baseURL":"`+provider.URL+`"}`))
	if err != nil || resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /api/agents = %v, %v", resp, err)
	}
	resp.Body.Close()

	select {
	case st := <-storedCh:
		if !st.HasWorkspace || st.ContainerID != "cid-node-1" {
			t.Fatalf("stored = %+v", st)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for node-1 checkpoint upload")
	}

	sbxName := SandboxName("atlas")
	clusterMu.Lock()
	entry := sandboxes[sbxName]
	entry.nodeDown = true
	nodesDown["node-1"] = true
	_ = entry.workerSrv.Close()
	_ = entry.workerMgr.Close()
	clusterMu.Unlock()

	select {
	case res := <-restoreCh:
		if res.ContainerID != "cid-node-2" || !res.HasWorkspace {
			t.Fatalf("restored = %+v", res)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for node-2 restore")
	}

	node2WS := filepath.Join(node2.podsDir, "pod-uid-2", "volumes", "kubernetes.io~empty-dir", "workspace")
	if b, err := os.ReadFile(filepath.Join(node2WS, "hello.txt")); err != nil || string(b) != "from-node-1" {
		t.Fatalf("node-2 workspace hello.txt = (%q, %v)", b, err)
	}
	if link, err := os.Readlink(filepath.Join(node2WS, "link.txt")); err != nil || link != "hello.txt" {
		t.Fatalf("node-2 workspace link.txt = (%q, %v)", link, err)
	}
	if _, err := os.Stat(filepath.Join(node2WS, "stale.tmp")); !os.IsNotExist(err) {
		t.Fatalf("node-2 stale file still exists: %v", err)
	}

	node2.mu.Lock()
	gotCalls := append([][]string(nil), node2.runscCalls...)
	node2.mu.Unlock()
	wantSubcmds := []string{"state", "kill", "delete", "create", "restore"}
	if len(gotCalls) != len(wantSubcmds) {
		t.Fatalf("node-2 runsc calls = %v, want %v", gotCalls, wantSubcmds)
	}
	for i, sub := range wantSubcmds {
		if !slices.Contains(gotCalls[i], sub) {
			t.Errorf("node-2 call[%d] = %v, missing %q", i, gotCalls[i], sub)
		}
	}
	if !slices.Contains(gotCalls[4], "--background=false") {
		t.Errorf("node-2 restore missing --background=false: %v", gotCalls[4])
	}
}

func TestShimPreStartRestoreRecoveryE2E(t *testing.T) {
	var (
		weedMu   sync.Mutex
		weedObjs = map[string][]byte{}
	)
	weed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			b, _ := io.ReadAll(r.Body)
			weedMu.Lock()
			weedObjs[r.URL.Path] = b
			weedMu.Unlock()
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet:
			weedMu.Lock()
			b, ok := weedObjs[r.URL.Path]
			weedMu.Unlock()
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			_, _ = w.Write(b)
		}
	}))
	defer weed.Close()

	store, err := checkpoint.NewSeaweedStore(checkpoint.SeaweedConfig{FilerURL: weed.URL, Prefix: "/checkpoints", WorkDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	node2Stage := t.TempDir()
	node2Agent, err := nodeagent.NewServer(nodeagent.Config{
		LocalBackendConfig: checkpoint.LocalBackendConfig{
			Dumper:    checkpoint.NewRunscDumper(checkpoint.RunscConfig{WorkDir: t.TempDir()}),
			Restorer:  checkpoint.NewRunscRestorer(checkpoint.RunscConfig{}),
			Store:     store,
			StageRoot: node2Stage,
		},
		AuthToken: "test-node-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	node2Srv := httptest.NewServer(node2Agent.Handler())
	defer node2Srv.Close()

	memSrc := t.TempDir()
	wsSrc := t.TempDir()
	_ = os.WriteFile(filepath.Join(memSrc, "checkpoint.img"), []byte("shim-mem"), 0o600)
	_ = os.WriteFile(filepath.Join(wsSrc, "plan.md"), []byte("v2"), 0o644)
	if _, err := store.UploadSections(context.Background(), checkpoint.UploadMeta{
		TenantID:     "shim-t",
		AgentID:      "agt-shim",
		ContainerID:  "cid-node-1",
		CheckpointID: 5,
		OpType:       "user",
		HasWorkspace: true,
	}, []checkpoint.TarSection{
		{Prefix: "memory", Dir: memSrc},
		{Prefix: "workspace", Dir: wsSrc},
	}); err != nil {
		t.Fatal(err)
	}

	var (
		mu             sync.Mutex
		sandboxes      = map[string]sandboxCR{}
		postedSpecs    []sandboxCR
		nodesDown      = map[string]bool{}
		generation     int
		workerServers  []*http.Server
		workerManagers []*bus.Manager
		endpoints      = map[string]string{}
	)
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		for _, s := range workerServers {
			_ = s.Close()
		}
		for _, m := range workerManagers {
			_ = m.Close()
		}
	})

	k8sAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		const sbxPrefix = "/apis/agents.x-k8s.io/v1beta1/namespaces/anyagent/sandboxes"
		switch {
		case r.Method == http.MethodPost && r.URL.Path == sbxPrefix:
			var sbx sandboxCR
			_ = json.NewDecoder(r.Body).Decode(&sbx)
			tenantID := sbx.Metadata.Labels[labelTenant]
			ln, _ := bus.Listen("127.0.0.1:0")
			wSrv, wMgr := worker.NewHTTPServer(ln.Addr().String(), tenantID)
			go func() { _ = wSrv.Serve(ln) }()

			mu.Lock()
			generation++
			nodeName := sbx.Spec.PodTemplate.Spec.NodeName
			if nodeName == "" {
				nodeName = "node-1"
			}
			sbx.Status = sandboxStatus{
				PodIPs:     []string{ln.Addr().String()},
				NodeName:   nodeName,
				Conditions: []condition{{Type: "Ready", Status: "True"}},
			}
			sandboxes[sbx.Metadata.Name] = sbx
			postedSpecs = append(postedSpecs, sbx)
			workerServers = append(workerServers, wSrv)
			workerManagers = append(workerManagers, wMgr)
			endpoints[sbx.Metadata.Name] = ln.Addr().String()
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(sbx)

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, sbxPrefix+"/"):
			name := strings.TrimPrefix(r.URL.Path, sbxPrefix+"/")
			mu.Lock()
			sbx, ok := sandboxes[name]
			down := ok && nodesDown[sbx.Status.NodeName]
			mu.Unlock()
			if !ok {
				http.Error(w, `{"message":"not found"}`, http.StatusNotFound)
				return
			}
			if down {
				sbx.Status.Conditions = []condition{{Type: "Ready", Status: "False", Reason: "NodeLost"}}
			}
			_ = json.NewEncoder(w).Encode(sbx)

		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, sbxPrefix+"/"):
			name := strings.TrimPrefix(r.URL.Path, sbxPrefix+"/")
			mu.Lock()
			delete(sandboxes, name)
			mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/nodes":
			mu.Lock()
			n1Ready := map[bool]string{true: "False", false: "True"}[nodesDown["node-1"]]
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{"metadata": map[string]any{"name": "node-1"}, "status": map[string]any{"conditions": []map[string]any{{"type": "Ready", "status": n1Ready}}}},
					{"metadata": map[string]any{"name": "node-2"}, "status": map[string]any{"conditions": []map[string]any{{"type": "Ready", "status": "True"}}}},
				},
			})

		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v1/nodes/"):
			nodeName := strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/")
			mu.Lock()
			down := nodesDown[nodeName]
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"name": nodeName},
				"status":   map[string]any{"conditions": []map[string]any{{"type": "Ready", "status": map[bool]string{true: "False", false: "True"}[down]}}},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/api/v1/namespaces/anyagent/pods":
			sel := r.URL.Query().Get("labelSelector")
			if sel == nodeAgentLabelSelector {
				u, _ := url.Parse(node2Srv.URL)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"items": []map[string]any{{
						"metadata": map[string]any{"name": "node-agent-node-2"},
						"spec":     map[string]any{"nodeName": "node-2"},
						"status":   map[string]any{"phase": "Running", "podIP": u.Host},
					}},
				})
				return
			}
			_, tenantID, _ := strings.Cut(sel, labelTenant+"=")
			name := SandboxName(tenantID)
			mu.Lock()
			sbx, ok := sandboxes[name]
			down := ok && nodesDown[sbx.Status.NodeName]
			mu.Unlock()
			if !ok {
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"metadata": map[string]any{"name": name + "-pod", "uid": "uid-" + sbx.Status.NodeName},
					"spec":     map[string]any{"nodeName": sbx.Status.NodeName},
					"status": map[string]any{
						"phase":      map[bool]string{true: "Unknown", false: "Running"}[down],
						"conditions": []map[string]any{{"type": "Ready", "status": map[bool]string{true: "False", false: "True"}[down]}},
						"containerStatuses": []map[string]any{{
							"name":        "worker",
							"ready":       !down,
							"containerID": "containerd://cid-" + sbx.Status.NodeName,
						}},
					},
				}},
			})
		}
	}))
	defer k8sAPI.Close()

	k8sClient, err := NewK8sClient(K8sConfig{APIServer: k8sAPI.URL, Namespace: "anyagent", WorkerPort: 9090})
	if err != nil {
		t.Fatal(err)
	}
	nodeClient, err := nodeagent.NewClient(nodeagent.ClientConfig{
		EndpointResolver: func(ctx context.Context, nodeName string) (string, error) {
			return k8sClient.ResolveNodeAgentEndpoint(ctx, nodeName, 9091)
		},
		AuthToken: "test-node-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	ckptSvc, err := checkpoint.NewService(checkpoint.Options{
		Backend: nodeClient,
		TargetResolver: func(_ context.Context, tenantID, agentID string) (checkpoint.Target, error) {
			return checkpoint.Target{TenantID: tenantID, AgentID: agentID, ContainerID: "cid-node-1"}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer ckptSvc.Close()

	postStartCalled := false
	sbxMgr, err := NewManager(Options{
		K8s:            k8sClient,
		ReadyTimeout:   5 * time.Second,
		PollInterval:   10 * time.Millisecond,
		HealthInterval: 20 * time.Millisecond,
		Restorer: funcRestorer{
			prepare: func(ctx context.Context, tenantID, deadNode string, nextGen uint64) (*RestoreSpec, func(context.Context, RestoreTarget), error) {
				targetNode, err := k8sClient.SelectReadyNode(ctx, deadNode)
				if err != nil {
					return nil, nil, err
				}
				staged, found, err := ckptSvc.StageTarget(ctx, checkpoint.Target{
					TenantID: tenantID,
					NodeName: targetNode,
				}, nextGen)
				if err != nil || !found {
					return nil, nil, err
				}
				finalize := func(finCtx context.Context, rt RestoreTarget) {
					ckptSvc.PublishRestored(finCtx, rt.TenantID, staged.AgentID, staged.ToRestored(rt.ContainerID))
				}
				return &RestoreSpec{
					NodeName:          targetNode,
					HostImagePath:     staged.MemoryDir,
					WorkspaceHostPath: staged.WorkspaceDir,
				}, finalize, nil
			},
			restore: func(_ context.Context, _ RestoreTarget) error {
				postStartCalled = true
				return nil
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sbxMgr.Close()

	buses := bus.NewManager()
	defer buses.Close()
	restoredCh := make(chan checkpoint.Restored, 2)
	buses.OnTenant(func(_ string, b *bus.Bus) {
		if _, err := bus.Subscribe(context.Background(), b, string(checkpoint.EventRestored), func(_ context.Context, e bus.Event[checkpoint.Restored]) error {
			restoredCh <- e.Payload
			return nil
		}); err != nil {
			t.Errorf("bus.Subscribe EventRestored: %v", err)
		}
	})
	sbxMgr.AttachManager(buses)
	ckptSvc.AttachManager(buses)
	_ = buses.Bus("shim-t")

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if st, ok := sbxMgr.Status("shim-t"); ok && st.State == StateRunning {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	mu.Lock()
	nodesDown["node-1"] = true
	_ = workerServers[0].Close()
	_ = workerManagers[0].Close()
	mu.Unlock()

	select {
	case res := <-restoredCh:
		if res.ContainerID != "cid-node-2" || !res.HasWorkspace {
			t.Fatalf("restored = %+v", res)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for shim pre-start restore")
	}

	if postStartCalled {
		t.Fatal("post-start RestoreHook should not run when PrepareRestore staged shim restore")
	}

	mu.Lock()
	if len(postedSpecs) < 2 {
		mu.Unlock()
		t.Fatalf("expected 2 Sandbox POSTs, got %d", len(postedSpecs))
	}
	restoredSpec := postedSpecs[1]
	mu.Unlock()

	if restoredSpec.Spec.PodTemplate.Spec.NodeName != "node-2" {
		t.Fatalf("restored NodeName = %q, want node-2", restoredSpec.Spec.PodTemplate.Spec.NodeName)
	}
	imgPath := restoredSpec.Spec.PodTemplate.ObjectMeta.Annotations[annotationRestoreHostImagePath]
	if imgPath == "" || !strings.HasPrefix(imgPath, node2Stage) {
		t.Fatalf("restore annotation = %q, want prefix %q", imgPath, node2Stage)
	}
	if b, err := os.ReadFile(filepath.Join(imgPath, "checkpoint.img")); err != nil || string(b) != "shim-mem" {
		t.Fatalf("staged checkpoint.img = (%q, %v)", b, err)
	}
	if len(restoredSpec.Spec.PodTemplate.Spec.Volumes) != 1 || restoredSpec.Spec.PodTemplate.Spec.Volumes[0].HostPath == nil {
		t.Fatalf("restored workspace volume = %+v, want HostPath", restoredSpec.Spec.PodTemplate.Spec.Volumes)
	}
	wsPath := restoredSpec.Spec.PodTemplate.Spec.Volumes[0].HostPath.Path
	if b, err := os.ReadFile(filepath.Join(wsPath, "plan.md")); err != nil || string(b) != "v2" {
		t.Fatalf("staged workspace plan.md = (%q, %v)", b, err)
	}
}

func TestDeployK8sManifestsValid(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "deploy", "k8s", "controlplane-and-seaweedfs.yaml"))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	dec := yaml.NewDecoder(strings.NewReader(string(raw)))
	var (
		hasSeaweedSTS     bool
		hasNodeAgentDS    bool
		hasControlPlaneDP bool
	)
	for {
		var doc map[string]any
		err := dec.Decode(&doc)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode yaml doc: %v", err)
		}
		kind, _ := doc["kind"].(string)
		meta, _ := doc["metadata"].(map[string]any)
		name, _ := meta["name"].(string)
		spec, _ := doc["spec"].(map[string]any)
		switch {
		case kind == "StatefulSet" && name == "seaweedfs":
			hasSeaweedSTS = true
			if vcts, _ := spec["volumeClaimTemplates"].([]any); len(vcts) == 0 {
				t.Error("seaweedfs StatefulSet missing volumeClaimTemplates")
			}
		case kind == "DaemonSet" && name == "anyagent-node-agent":
			hasNodeAgentDS = true
			tpl, _ := spec["template"].(map[string]any)
			ps, _ := tpl["spec"].(map[string]any)
			ns, _ := ps["nodeSelector"].(map[string]any)
			if ns[labelGVisorNode] != "true" {
				t.Errorf("node-agent nodeSelector = %v, want %s=true", ns, labelGVisorNode)
			}
		case kind == "Deployment" && name == "anyagent-controlplane":
			hasControlPlaneDP = true
			tpl, _ := spec["template"].(map[string]any)
			ps, _ := tpl["spec"].(map[string]any)
			if vols, _ := ps["volumes"].([]any); len(vols) > 0 {
				t.Errorf("controlplane should not mount node-local hostPath volumes: %v", vols)
			}
		}
	}
	if !hasSeaweedSTS || !hasNodeAgentDS || !hasControlPlaneDP {
		t.Fatalf("manifest resources missing: seaweedSTS=%v nodeAgentDS=%v controlPlaneDP=%v",
			hasSeaweedSTS, hasNodeAgentDS, hasControlPlaneDP)
	}
}
