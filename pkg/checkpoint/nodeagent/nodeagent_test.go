package nodeagent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"go.uber.org/zap/zapcore"

	"anyagent/pkg/checkpoint"
	"anyagent/pkg/ctxmgr/event"
	"anyagent/pkg/logs"
)

func TestNodeAgentFailClosedAuthAndPathValidation(t *testing.T) {
	ctx := context.Background()
	weed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer weed.Close()
	store, err := checkpoint.NewSeaweedStore(checkpoint.SeaweedConfig{FilerURL: weed.URL, WorkDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	runscCfg := checkpoint.RunscConfig{
		WorkDir: t.TempDir(),
		Runner:  func(_ context.Context, _ string, _ ...string) ([]byte, error) { return []byte("ok"), nil },
	}
	podsDir := t.TempDir()
	bundleRoot := t.TempDir()

	// Empty or whitespace-only AuthToken without AllowInsecureNoAuth must fail closed at construction.
	for _, tok := range []string{"", "   \t\n "} {
		if _, err := NewServer(Config{
			LocalBackendConfig: checkpoint.LocalBackendConfig{
				Dumper:         checkpoint.NewRunscDumper(runscCfg),
				Restorer:       checkpoint.NewRunscRestorer(runscCfg),
				Store:          store,
				KubeletPodsDir: podsDir,
				BundleRoot:     bundleRoot,
			},
			AuthToken: tok,
		}); err == nil {
			t.Fatalf("NewServer succeeded with AuthToken=%q and AllowInsecureNoAuth=false", tok)
		}
	}

	// Untrimmed AuthToken in Config must be trimmed so trimmed Bearer tokens authenticate.
	ag, err := NewServer(Config{
		LocalBackendConfig: checkpoint.LocalBackendConfig{
			Dumper:         checkpoint.NewRunscDumper(runscCfg),
			Restorer:       checkpoint.NewRunscRestorer(runscCfg),
			Store:          store,
			KubeletPodsDir: podsDir,
			BundleRoot:     bundleRoot,
			StageRoot:      t.TempDir(),
		},
		AuthToken: "  tok-secret-1 \n",
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	srv := httptest.NewServer(ag.Handler())
	defer srv.Close()

	client, err := NewClient(ClientConfig{
		EndpointResolver: func(_ context.Context, _ string) (string, error) { return srv.URL, nil },
		AuthToken:        "tok-secret-1",
	})
	if err != nil {
		t.Fatal(err)
	}

	// Valid trimmed token authenticates (404 from SeaweedFS -> found=false, err=nil).
	if _, found, err := client.Restore(ctx, checkpoint.Target{
		TenantID:    "t1",
		ContainerID: "cid-1",
		NodeName:    "n1",
	}); err != nil || found {
		t.Fatalf("Restore with trimmed token = (found=%v, err=%v), want (false, nil)", found, err)
	}

	// Case-insensitive Bearer scheme and surrounding whitespace around token authenticate via authutil.ParseBearer.
	for _, hdr := range []string{"Bearer   tok-secret-1  ", "bearer tok-secret-1"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/restore",
			bytes.NewBufferString(`{"target":{"tenantID":"t1","containerID":"cid-1"}}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", hdr)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("POST /v1/restore (%q) status = %d, want 200", hdr, resp.StatusCode)
		}
	}

	// Capture audit logs for unauthorized requests and ensure secret token is never logged.
	var logBuf bytes.Buffer
	logs.Init(logs.WithOutput(&logBuf), logs.WithJSON(), logs.WithLevel(zapcore.WarnLevel))
	t.Cleanup(func() { logs.Init() })

	badAuthHeaders := []struct {
		name   string
		header string
		reason string
	}{
		{"missing header", "", "missing_bearer_token"},
		{"non-bearer scheme", "Basic dXNlcjpwYXNz", "missing_bearer_token"},
		{"empty bearer token", "Bearer    ", "missing_bearer_token"},
		{"wrong token", "Bearer wrong-secret-xyz", "invalid_token"},
	}
	for _, tc := range badAuthHeaders {
		logBuf.Reset()
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/checkpoint",
			strings.NewReader(`{"target":{"tenantID":"t1","containerID":"cid-1"}}`))
		if err != nil {
			t.Fatal(err)
		}
		if tc.header != "" {
			r.Header.Set("Authorization", tc.header)
		}
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		var errBody map[string]string
		_ = json.NewDecoder(res.Body).Decode(&errBody)
		res.Body.Close()
		if res.StatusCode != http.StatusUnauthorized {
			t.Errorf("%s: status = %d, want 401", tc.name, res.StatusCode)
		}
		if errBody["error"] == "" {
			t.Errorf("%s: expected JSON error payload", tc.name)
		}
		line := logBuf.String()
		if !strings.Contains(line, `"nodeagent: unauthorized request"`) || !strings.Contains(line, tc.reason) {
			t.Errorf("%s: audit log = %q, want unauthorized warning with reason %q", tc.name, line, tc.reason)
		}
		if strings.Contains(line, "tok-secret-1") || strings.Contains(line, "wrong-secret-xyz") {
			t.Errorf("%s: audit log leaked token value: %q", tc.name, line)
		}
	}

	// Invalid / missing / mismatched TenantID on /v1/checkpoint must return 400.
	invalidTenantPayloads := []struct {
		name string
		body string
	}{
		{"empty tenantID", `{"target":{"tenantID":"","containerID":"cid-1"}}`},
		{"whitespace tenantID", `{"target":{"tenantID":"   ","containerID":"cid-1"}}`},
		{"traversal tenantID", `{"target":{"tenantID":"../evil","containerID":"cid-1"}}`},
		{"slash tenantID", `{"target":{"tenantID":"a/b","containerID":"cid-1"}}`},
		{"mismatched meta tenantID", `{"target":{"tenantID":"t1","containerID":"cid-1"},"meta":{"tenantID":"t2"}}`},
	}
	for _, tc := range invalidTenantPayloads {
		r, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/v1/checkpoint", strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		r.Header.Set("Authorization", "Bearer tok-secret-1")
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusBadRequest {
			t.Errorf("POST /v1/checkpoint (%s): status = %d, want 400", tc.name, res.StatusCode)
		}
	}

	outsideDir := t.TempDir()
	escapeLink := filepath.Join(podsDir, "escape-ws")
	if err := os.Symlink(outsideDir, escapeLink); err != nil {
		t.Fatal(err)
	}
	danglingLink := filepath.Join(podsDir, "dangling-ws")
	if err := os.Symlink(filepath.Join(outsideDir, "nonexistent"), danglingLink); err != nil {
		t.Fatal(err)
	}

	badTargets := []struct {
		name   string
		target checkpoint.Target
	}{
		{"tenantID empty", checkpoint.Target{TenantID: "", ContainerID: "cid-1", NodeName: "n1"}},
		{"tenantID traversal", checkpoint.Target{TenantID: "../evil", ContainerID: "cid-1", NodeName: "n1"}},
		{"containerID traversal", checkpoint.Target{TenantID: "t1", ContainerID: "../evil", NodeName: "n1"}},
		{"podUID slash", checkpoint.Target{TenantID: "t1", ContainerID: "cid-1", PodUID: "a/b", NodeName: "n1"}},
		{"workspace outside podsDir", checkpoint.Target{TenantID: "t1", ContainerID: "cid-1", NodeName: "n1", WorkspacePath: outsideDir}},
		{"workspace relative", checkpoint.Target{TenantID: "t1", ContainerID: "cid-1", NodeName: "n1", WorkspacePath: "relative/ws"}},
		{"workspace dotdot", checkpoint.Target{TenantID: "t1", ContainerID: "cid-1", NodeName: "n1", WorkspacePath: filepath.Join(podsDir, "..", "etc")}},
		{"workspace symlink escape", checkpoint.Target{TenantID: "t1", ContainerID: "cid-1", NodeName: "n1", WorkspacePath: escapeLink}},
		{"workspace dangling symlink", checkpoint.Target{TenantID: "t1", ContainerID: "cid-1", NodeName: "n1", WorkspacePath: danglingLink}},
		{"rootfs outside bundleRoot", checkpoint.Target{TenantID: "t1", ContainerID: "cid-1", NodeName: "n1", RootfsPath: outsideDir}},
	}
	for _, tc := range badTargets {
		if _, err := client.Checkpoint(ctx, tc.target, checkpoint.UploadMeta{OpType: event.OpUser}); err == nil {
			t.Errorf("Checkpoint accepted %s: %+v", tc.name, tc.target)
		}
		if _, _, err := client.Restore(ctx, tc.target); err == nil {
			t.Errorf("Restore accepted %s: %+v", tc.name, tc.target)
		}
	}

	// UploadMeta wire JSON must use camelCase keys.
	raw, err := json.Marshal(checkpoint.UploadMeta{
		TenantID:     "t1",
		AgentID:      "a1",
		ContainerID:  "c1",
		CheckpointID: 2,
		OpType:       event.OpUser,
		Head:         true,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, wantKey := range []string{`"tenantID"`, `"agentID"`, `"containerID"`, `"checkpointID"`, `"opType"`, `"head"`} {
		if !strings.Contains(string(raw), wantKey) {
			t.Errorf("UploadMeta JSON %s missing camelCase key %s", raw, wantKey)
		}
	}
}

func TestNodeAgentBodyLimitAndErrorHandling(t *testing.T) {
	ctx := context.Background()
	weed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer weed.Close()
	store, err := checkpoint.NewSeaweedStore(checkpoint.SeaweedConfig{FilerURL: weed.URL, WorkDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	runscCfg := checkpoint.RunscConfig{
		WorkDir: t.TempDir(),
		Runner: func(_ context.Context, _ string, _ ...string) ([]byte, error) {
			return nil, errors.New("runsc failed")
		},
	}
	ag, err := NewServer(Config{
		LocalBackendConfig: checkpoint.LocalBackendConfig{
			Dumper:         checkpoint.NewRunscDumper(runscCfg),
			Restorer:       checkpoint.NewRunscRestorer(runscCfg),
			Store:          store,
			KubeletPodsDir: t.TempDir(),
			BundleRoot:     t.TempDir(),
			StageRoot:      t.TempDir(),
		},
		AuthToken: "limit-secret",
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(ag.Handler())
	defer srv.Close()

	// Oversized body (> 1 MiB) must return 413 with JSON error on all mutation endpoints.
	oversized := `{"target":{"tenantID":"` + strings.Repeat("a", maxRequestBodyBytes+64) + `","containerID":"cid-1"}}`
	for _, path := range []string{"/v1/checkpoint", "/v1/restore", "/v1/stage"} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+path, strings.NewReader(oversized))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer limit-secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var payload map[string]string
		decErr := json.NewDecoder(resp.Body).Decode(&payload)
		resp.Body.Close()
		if resp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Errorf("POST %s oversized status = %d, want 413", path, resp.StatusCode)
		}
		if decErr != nil || !strings.Contains(payload["error"], "too large") {
			t.Errorf("POST %s oversized body = (%+v, err=%v), want JSON too large error", path, payload, decErr)
		}
		if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Errorf("POST %s oversized Content-Type = %q, want application/json", path, ct)
		}
	}

	// Consistent 500 JSON error mapping on backend failures across checkpoint/restore/stage.
	for _, tc := range []struct {
		path string
		body string
	}{
		{"/v1/checkpoint", `{"target":{"tenantID":"t1","containerID":"cid-1"}}`},
		{"/v1/restore", `{"target":{"tenantID":"t1","containerID":"cid-1"}}`},
		{"/v1/stage", `{"target":{"tenantID":"t1"},"generation":1}`},
	} {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+tc.path, strings.NewReader(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer limit-secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var payload map[string]string
		decErr := json.NewDecoder(resp.Body).Decode(&payload)
		resp.Body.Close()
		if resp.StatusCode != http.StatusInternalServerError {
			t.Errorf("POST %s backend error status = %d, want 500", tc.path, resp.StatusCode)
		}
		if decErr != nil || payload["error"] == "" {
			t.Errorf("POST %s backend error body = (%+v, err=%v)", tc.path, payload, decErr)
		}
	}

	// Client.postJSON wraps JSON decode errors with endpoint context.
	badJSONSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("{not-json"))
	}))
	defer badJSONSrv.Close()
	c, err := NewClient(ClientConfig{
		EndpointResolver: func(_ context.Context, _ string) (string, error) { return badJSONSrv.URL, nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Checkpoint(ctx, checkpoint.Target{TenantID: "t1", ContainerID: "c1", NodeName: "n1"}, checkpoint.UploadMeta{})
	if err == nil || !strings.Contains(err.Error(), "decode POST") {
		t.Fatalf("Client.Checkpoint(bad json) err = %v, want wrapped decode error", err)
	}
}

func TestNodeAgentEndToEndAuthCheckpointRestoreAndStage(t *testing.T) {
	ctx := context.Background()
	var (
		mu      sync.Mutex
		objects = map[string][]byte{}
	)
	weed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			b, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			mu.Lock()
			objects[r.URL.Path] = b
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet:
			mu.Lock()
			b, ok := objects[r.URL.Path]
			mu.Unlock()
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

	store, err := checkpoint.NewSeaweedStore(checkpoint.SeaweedConfig{FilerURL: weed.URL, Prefix: "/ckpts", WorkDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}

	podsDir := t.TempDir()
	bundleRoot := t.TempDir()
	stageRoot := t.TempDir()

	pod1WS := filepath.Join(podsDir, "uid-1", "volumes", "kubernetes.io~empty-dir", "workspace")
	if err := os.MkdirAll(pod1WS, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pod1WS, "state.txt"), []byte("v1-state"), 0o644); err != nil {
		t.Fatal(err)
	}
	rootfs1 := filepath.Join(bundleRoot, "cid-1", "upper")
	if err := os.MkdirAll(rootfs1, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rootfs1, "root.cfg"), []byte("root-v1"), 0o644); err != nil {
		t.Fatal(err)
	}

	pod2Bundle := filepath.Join(bundleRoot, "cid-2")
	if err := os.MkdirAll(pod2Bundle, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pod2Bundle, "config.json"), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var restoredMem string
	runscCfg := checkpoint.RunscConfig{
		Binary:          "runsc",
		RootArgs:        []string{"--root=/run/containerd/runsc/k8s.io"},
		WorkDir:         t.TempDir(),
		BundleRoot:      bundleRoot,
		ReplaceExisting: true,
		Runner: func(_ context.Context, _ string, args ...string) ([]byte, error) {
			if slices.Contains(args, "checkpoint") {
				for _, a := range args {
					if imgDir, ok := strings.CutPrefix(a, "--image-path="); ok {
						_ = os.MkdirAll(imgDir, 0o755)
						_ = os.WriteFile(filepath.Join(imgDir, "checkpoint.img"), []byte("node-mem"), 0o600)
					}
				}
			}
			if slices.Contains(args, "restore") {
				for _, a := range args {
					if imgDir, ok := strings.CutPrefix(a, "--image-path="); ok {
						b, err := os.ReadFile(filepath.Join(imgDir, "checkpoint.img"))
						if err != nil {
							return nil, err
						}
						restoredMem = string(b)
					}
				}
			}
			return []byte("ok"), nil
		},
	}

	agent, err := NewServer(Config{
		LocalBackendConfig: checkpoint.LocalBackendConfig{
			Dumper:         checkpoint.NewRunscDumper(runscCfg),
			Restorer:       checkpoint.NewRunscRestorer(runscCfg),
			Store:          store,
			KubeletPodsDir: podsDir,
			BundleRoot:     bundleRoot,
			StageRoot:      stageRoot,
		},
		AuthToken: "secret-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(agent.Handler())
	defer srv.Close()

	badClient, err := NewClient(ClientConfig{
		EndpointResolver: func(_ context.Context, _ string) (string, error) { return srv.URL, nil },
		AuthToken:        "wrong",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := badClient.Checkpoint(ctx, checkpoint.Target{TenantID: "t1", ContainerID: "cid-1", NodeName: "n1"}, checkpoint.UploadMeta{}); err == nil {
		t.Fatal("expected 401 with wrong bearer token")
	}

	var auditBuf bytes.Buffer
	logs.Init(logs.WithOutput(&auditBuf), logs.WithJSON(), logs.WithLevel(zapcore.InfoLevel))
	t.Cleanup(func() { logs.Init() })

	client, err := NewClient(ClientConfig{
		EndpointResolver: func(_ context.Context, _ string) (string, error) { return srv.URL, nil },
		AuthToken:        "secret-token",
	})
	if err != nil {
		t.Fatal(err)
	}

	stored, err := client.Checkpoint(ctx, checkpoint.Target{
		TenantID:    "t1",
		AgentID:     "agt-1",
		ContainerID: "cid-1",
		NodeName:    "n1",
		PodUID:      "uid-1",
		RootfsPath:  rootfs1,
	}, checkpoint.UploadMeta{CheckpointID: 3, OpType: event.OpUser})
	if err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if !stored.HasWorkspace || !stored.HasRootfs {
		t.Fatalf("stored flags = %+v, want HasWorkspace and HasRootfs", stored)
	}

	pod2WS := filepath.Join(podsDir, "uid-2", "volumes", "kubernetes.io~empty-dir", "workspace")
	rootfs2 := filepath.Join(bundleRoot, "cid-2", "upper")
	res, found, err := client.Restore(ctx, checkpoint.Target{
		TenantID:    "t1",
		ContainerID: "cid-2",
		NodeName:    "n2",
		PodUID:      "uid-2",
		RootfsPath:  rootfs2,
	})
	if err != nil || !found {
		t.Fatalf("Restore = (%+v, %v, %v)", res, found, err)
	}
	if restoredMem != "node-mem" || res.AgentID != "agt-1" || !res.HasWorkspace || !res.HasRootfs || res.OpType != event.OpUser {
		t.Fatalf("restored mismatch: mem=%q res=%+v", restoredMem, res)
	}
	gotWS, err := os.ReadFile(filepath.Join(pod2WS, "state.txt"))
	if err != nil || string(gotWS) != "v1-state" {
		t.Fatalf("restored workspace = (%q, %v)", gotWS, err)
	}
	gotRoot, err := os.ReadFile(filepath.Join(rootfs2, "root.cfg"))
	if err != nil || string(gotRoot) != "root-v1" {
		t.Fatalf("restored rootfs = (%q, %v)", gotRoot, err)
	}

	staged, found, err := client.Stage(ctx, checkpoint.Target{TenantID: "t1", NodeName: "n2"}, 2)
	if err != nil || !found {
		t.Fatalf("Stage = (%+v, %v, %v)", staged, found, err)
	}
	if b, err := os.ReadFile(filepath.Join(staged.MemoryDir, "checkpoint.img")); err != nil || string(b) != "node-mem" {
		t.Fatalf("staged memory = (%q, %v)", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(staged.WorkspaceDir, "state.txt")); err != nil || string(b) != "v1-state" {
		t.Fatalf("staged workspace = (%q, %v)", b, err)
	}

	auditLogs := auditBuf.String()
	for _, want := range []string{
		`"nodeagent: checkpoint completed"`,
		`"nodeagent: restore completed"`,
		`"nodeagent: stage completed"`,
	} {
		if !strings.Contains(auditLogs, want) {
			t.Errorf("audit logs missing %s:\n%s", want, auditLogs)
		}
	}
	if strings.Contains(auditLogs, "secret-token") {
		t.Errorf("audit logs leaked auth token:\n%s", auditLogs)
	}
}
