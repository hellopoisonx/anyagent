package checkpoint

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestRunscRestorerBundleDiscoveryAndReplace(t *testing.T) {
	ctx := context.Background()
	bundleRoot := t.TempDir()
	imgDir := t.TempDir()
	memDir := filepath.Join(imgDir, "memory")
	if err := os.MkdirAll(memDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(memDir, "checkpoint.img"), []byte("mem"), 0o600); err != nil {
		t.Fatal(err)
	}

	restorer := NewRunscRestorer(RunscConfig{
		Binary:          "runsc",
		RootArgs:        []string{"--root=/run/containerd/runsc/k8s.io"},
		BundleRoot:      bundleRoot,
		ReplaceExisting: true,
		Runner:          func(_ context.Context, _ string, _ ...string) ([]byte, error) { return nil, nil },
	})
	if err := restorer.Restore(ctx, "cid-missing", imgDir); err == nil {
		t.Fatal("expected error when OCI bundle config.json is missing")
	}

	bundleDir := filepath.Join(bundleRoot, "cid-1")
	if err := os.MkdirAll(bundleDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bundleDir, "config.json"), []byte(`{"ociVersion":"1.0.2"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var calls [][]string
	restorer = NewRunscRestorer(RunscConfig{
		Binary:          "runsc",
		RootArgs:        []string{"--root=/run/containerd/runsc/k8s.io"},
		BundleRoot:      bundleRoot,
		ReplaceExisting: true,
		Runner: func(_ context.Context, _ string, args ...string) ([]byte, error) {
			calls = append(calls, append([]string(nil), args...))
			return []byte("ok"), nil
		},
	})
	if err := restorer.Restore(ctx, "cid-1", imgDir); err != nil {
		t.Fatalf("Restore(existing): %v", err)
	}
	wantSubcmds := []string{"state", "kill", "delete", "create", "restore"}
	if len(calls) != len(wantSubcmds) {
		t.Fatalf("got %d calls %v, want %v", len(calls), calls, wantSubcmds)
	}
	for i, sub := range wantSubcmds {
		if !slices.Contains(calls[i], sub) {
			t.Errorf("call[%d] = %v, want subcommand %q", i, calls[i], sub)
		}
	}
	if !slices.Contains(calls[3], "--bundle="+bundleDir) {
		t.Errorf("create args = %v, want --bundle=%s", calls[3], bundleDir)
	}
	if !slices.Contains(calls[4], "--image-path="+memDir) || !slices.Contains(calls[4], "--background=false") {
		t.Errorf("restore args = %v, want --image-path=%s and --background=false", calls[4], memDir)
	}

	calls = nil
	restorer = NewRunscRestorer(RunscConfig{
		Binary:          "runsc",
		RootArgs:        []string{"--root=/run/containerd/runsc/k8s.io"},
		BundleRoot:      bundleRoot,
		ReplaceExisting: true,
		Runner: func(_ context.Context, _ string, args ...string) ([]byte, error) {
			calls = append(calls, append([]string(nil), args...))
			if slices.Contains(args, "state") {
				return []byte("not found"), os.ErrNotExist
			}
			return []byte("ok"), nil
		},
	})
	if err := restorer.Restore(ctx, "cid-1", imgDir); err != nil {
		t.Fatalf("Restore(absent): %v", err)
	}
	wantAbsent := []string{"state", "create", "restore"}
	if len(calls) != len(wantAbsent) {
		t.Fatalf("absent container calls = %v, want %v", calls, wantAbsent)
	}
}

func TestUnifiedArchiveExtractSyncAndOverlayParser(t *testing.T) {
	ctx := context.Background()
	memDir := t.TempDir()
	wsDir := t.TempDir()
	rootfsDir := t.TempDir()

	if err := os.WriteFile(filepath.Join(memDir, "checkpoint.img"), []byte("mem-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(wsDir, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsDir, "sub", "app.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("sub/app.go", filepath.Join(wsDir, "latest.go")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rootfsDir, "patched.conf"), []byte("x=1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	err := ArchiveSectionsTarGZ(ctx, &buf, []TarSection{
		{Prefix: "memory", Dir: memDir},
		{Prefix: "workspace", Dir: wsDir},
		{Prefix: "rootfs", Dir: rootfsDir},
	})
	if err != nil {
		t.Fatalf("ArchiveSectionsTarGZ: %v", err)
	}

	extracted := t.TempDir()
	if err := ExtractTarGZ(ctx, &buf, extracted); err != nil {
		t.Fatalf("ExtractTarGZ: %v", err)
	}
	linkTarget, err := os.Readlink(filepath.Join(extracted, "workspace", "latest.go"))
	if err != nil || linkTarget != "sub/app.go" {
		t.Fatalf("extracted symlink = (%q, %v), want sub/app.go", linkTarget, err)
	}

	dstWS := t.TempDir()
	if err := os.WriteFile(filepath.Join(dstWS, "stale.tmp"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := SyncDir(ctx, filepath.Join(extracted, "workspace"), dstWS); err != nil {
		t.Fatalf("SyncDir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dstWS, "stale.tmp")); !os.IsNotExist(err) {
		t.Fatalf("stale file not removed: %v", err)
	}
	gotApp, err := os.ReadFile(filepath.Join(dstWS, "sub", "app.go"))
	if err != nil || string(gotApp) != "package main\n" {
		t.Fatalf("synced app.go = (%q, %v)", gotApp, err)
	}
	gotLink, err := os.Readlink(filepath.Join(dstWS, "latest.go"))
	if err != nil || gotLink != "sub/app.go" {
		t.Fatalf("synced symlink = (%q, %v)", gotLink, err)
	}

	for _, badLink := range []string{"/etc/passwd", "../../escape"} {
		var badBuf bytes.Buffer
		gz := gzip.NewWriter(&badBuf)
		tw := tar.NewWriter(gz)
		_ = tw.WriteHeader(&tar.Header{
			Name:     "workspace/evil",
			Typeflag: tar.TypeSymlink,
			Linkname: badLink,
			Mode:     0o777,
		})
		_ = tw.Close()
		_ = gz.Close()
		if err := ExtractTarGZ(ctx, &badBuf, t.TempDir()); err == nil {
			t.Fatalf("ExtractTarGZ accepted unsafe symlink target %q", badLink)
		}
	}

	mountinfo := strings.Join([]string{
		"100 1 0:45 / /run/containerd/io.containerd.runtime.v2.task/k8s.io/other/rootfs rw - tmpfs tmpfs rw",
		"101 1 0:46 / /run/containerd/io.containerd.runtime.v2.task/k8s.io/cid-9/rootfs rw,relatime - overlay overlay rw,lowerdir=/lower,upperdir=/var/lib/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots/42/fs,workdir=/work",
	}, "\n")
	gotUpper := ParseOverlayUpperDir(strings.NewReader(mountinfo), "/run/containerd/io.containerd.runtime.v2.task/k8s.io/cid-9/rootfs")
	wantUpper := "/var/lib/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots/42/fs"
	if gotUpper != wantUpper {
		t.Fatalf("ParseOverlayUpperDir = %q, want %q", gotUpper, wantUpper)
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

	store, err := NewSeaweedUploader(SeaweedConfig{FilerURL: weed.URL, Prefix: "/ckpts", WorkDir: t.TempDir()})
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
	rootfs1 := t.TempDir()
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
	runscCfg := RunscConfig{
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

	agent, err := NewNodeAgent(NodeAgentConfig{
		Dumper:         NewRunscDumper(runscCfg),
		Restorer:       NewRunscRestorer(runscCfg),
		Uploader:       store,
		Downloader:     store,
		KubeletPodsDir: podsDir,
		BundleRoot:     bundleRoot,
		StageRoot:      stageRoot,
		AuthToken:      "secret-token",
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(agent.Handler())
	defer srv.Close()

	badClient, err := NewNodeClient(NodeClientConfig{
		EndpointResolver: func(_ context.Context, _ string) (string, error) { return srv.URL, nil },
		AuthToken:        "wrong",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := badClient.CheckpointNode(ctx, Target{TenantID: "t1", ContainerID: "cid-1", NodeName: "n1"}, UploadMeta{}); err == nil {
		t.Fatal("expected 401 with wrong bearer token")
	}

	client, err := NewNodeClient(NodeClientConfig{
		EndpointResolver: func(_ context.Context, _ string) (string, error) { return srv.URL, nil },
		AuthToken:        "secret-token",
	})
	if err != nil {
		t.Fatal(err)
	}

	stored, err := client.CheckpointNode(ctx, Target{
		TenantID:    "t1",
		AgentID:     "agt-1",
		ContainerID: "cid-1",
		NodeName:    "n1",
		PodUID:      "uid-1",
		RootfsPath:  rootfs1,
	}, UploadMeta{CheckpointID: 3, OpType: "user"})
	if err != nil {
		t.Fatalf("CheckpointNode: %v", err)
	}
	if !stored.HasWorkspace || !stored.HasRootfs {
		t.Fatalf("stored flags = %+v, want HasWorkspace and HasRootfs", stored)
	}

	pod2WS := filepath.Join(podsDir, "uid-2", "volumes", "kubernetes.io~empty-dir", "workspace")
	rootfs2 := t.TempDir()
	res, found, err := client.RestoreNode(ctx, Target{
		TenantID:    "t1",
		ContainerID: "cid-2",
		NodeName:    "n2",
		PodUID:      "uid-2",
		RootfsPath:  rootfs2,
	})
	if err != nil || !found {
		t.Fatalf("RestoreNode = (%+v, %v, %v)", res, found, err)
	}
	if restoredMem != "node-mem" || res.AgentID != "agt-1" || !res.HasWorkspace || !res.HasRootfs {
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

	staged, found, err := client.StageNode(ctx, Target{TenantID: "t1", NodeName: "n2"}, 2)
	if err != nil || !found {
		t.Fatalf("StageNode = (%+v, %v, %v)", staged, found, err)
	}
	if b, err := os.ReadFile(filepath.Join(staged.MemoryDir, "checkpoint.img")); err != nil || string(b) != "node-mem" {
		t.Fatalf("staged memory = (%q, %v)", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(staged.WorkspaceDir, "state.txt")); err != nil || string(b) != "v1-state" {
		t.Fatalf("staged workspace = (%q, %v)", b, err)
	}
}
