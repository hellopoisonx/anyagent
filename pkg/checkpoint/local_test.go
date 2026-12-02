package checkpoint

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"anyagent/pkg/ctxmgr/event"
)

func newTestSeaweedStore(t *testing.T) *SeaweedStore {
	t.Helper()
	store, _ := newTestSeaweedStoreWithLookup(t, "/ckpts")
	return store
}

func newTestSeaweedStoreWithLookup(t *testing.T, prefix string) (*SeaweedStore, func(string) []byte) {
	t.Helper()
	var (
		mu      sync.Mutex
		objects = map[string][]byte{}
	)
	weed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPut:
			data, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			mu.Lock()
			objects[r.URL.Path] = data
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
		case http.MethodGet:
			mu.Lock()
			data, ok := objects[r.URL.Path]
			mu.Unlock()
			if !ok {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			_, _ = w.Write(data)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(weed.Close)

	store, err := NewSeaweedStore(SeaweedConfig{
		FilerURL: weed.URL,
		Prefix:   prefix,
		WorkDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewSeaweedStore: %v", err)
	}
	lookup := func(path string) []byte {
		mu.Lock()
		defer mu.Unlock()
		return objects[path]
	}
	return store, lookup
}

type noopDumper struct{}

func (noopDumper) Dump(_ context.Context, _ string) (string, func(), error) {
	return "", func() {}, nil
}

type stubRestorer struct {
	fn func(ctx context.Context, containerID, imageDir string) error
}

func (r stubRestorer) Restore(ctx context.Context, containerID, imageDir string) error {
	if r.fn != nil {
		return r.fn(ctx, containerID, imageDir)
	}
	return nil
}

func TestLocalBackendRestoreAndStageSectionHonesty(t *testing.T) {
	ctx := context.Background()
	store := newTestSeaweedStore(t)

	memDir := t.TempDir()
	wsSrc := t.TempDir()
	rootfsSrc := t.TempDir()
	if err := os.WriteFile(filepath.Join(memDir, "checkpoint.img"), []byte("mem"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsSrc, "note.txt"), []byte("ws-data"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rootfsSrc, "etc.conf"), []byte("rfs-data"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Upload full archive containing memory, workspace, and rootfs.
	if _, err := store.UploadSections(ctx, UploadMeta{
		TenantID:     "t-full",
		AgentID:      "agt-1",
		ContainerID:  "cid-src",
		CheckpointID: 1,
		OpType:       event.OpUser,
		HasWorkspace: true,
		HasRootfs:    true,
	}, []TarSection{
		{Prefix: "memory", Dir: memDir},
		{Prefix: "workspace", Dir: wsSrc},
		{Prefix: "rootfs", Dir: rootfsSrc},
	}); err != nil {
		t.Fatalf("UploadSections: %v", err)
	}

	backend, err := NewLocalBackend(LocalBackendConfig{
		Dumper:         noopDumper{},
		Restorer:       stubRestorer{},
		Store:          store,
		KubeletPodsDir: t.TempDir(),
		BundleRoot:     t.TempDir(),
		StageRoot:      t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewLocalBackend: %v", err)
	}

	// 1. Neither workspace nor rootfs target path resolved -> both flags must be false.
	res, found, err := backend.Restore(ctx, Target{
		TenantID:    "t-full",
		ContainerID: "cid-dst-1",
	})
	if err != nil || !found {
		t.Fatalf("Restore(no paths) = (%+v, %v, %v)", res, found, err)
	}
	if res.HasWorkspace || res.HasRootfs {
		t.Fatalf("Restore(no paths) reported HasWorkspace=%v HasRootfs=%v, want false/false",
			res.HasWorkspace, res.HasRootfs)
	}

	// 2. Only workspace path resolved -> HasWorkspace=true, HasRootfs=false.
	wsDst := t.TempDir()
	res, found, err = backend.Restore(ctx, Target{
		TenantID:      "t-full",
		ContainerID:   "cid-dst-2",
		WorkspacePath: wsDst,
	})
	if err != nil || !found {
		t.Fatalf("Restore(ws only) = (%+v, %v, %v)", res, found, err)
	}
	if !res.HasWorkspace || res.HasRootfs {
		t.Fatalf("Restore(ws only) reported HasWorkspace=%v HasRootfs=%v, want true/false",
			res.HasWorkspace, res.HasRootfs)
	}
	if b, err := os.ReadFile(filepath.Join(wsDst, "note.txt")); err != nil || string(b) != "ws-data" {
		t.Fatalf("restored workspace note.txt = (%q, %v)", b, err)
	}

	// 3. Both workspace and rootfs paths resolved -> both true and synced.
	wsDst2 := t.TempDir()
	rfsDst2 := t.TempDir()
	res, found, err = backend.Restore(ctx, Target{
		TenantID:      "t-full",
		ContainerID:   "cid-dst-3",
		WorkspacePath: wsDst2,
		RootfsPath:    rfsDst2,
	})
	if err != nil || !found {
		t.Fatalf("Restore(both) = (%+v, %v, %v)", res, found, err)
	}
	if !res.HasWorkspace || !res.HasRootfs {
		t.Fatalf("Restore(both) reported HasWorkspace=%v HasRootfs=%v, want true/true",
			res.HasWorkspace, res.HasRootfs)
	}
	if b, err := os.ReadFile(filepath.Join(rfsDst2, "etc.conf")); err != nil || string(b) != "rfs-data" {
		t.Fatalf("restored rootfs etc.conf = (%q, %v)", b, err)
	}

	// 4. Archive missing workspace & rootfs even though manifest claims them -> both false on Restore and Stage.
	if _, err := store.UploadSections(ctx, UploadMeta{
		TenantID:     "t-mem-only",
		AgentID:      "agt-2",
		ContainerID:  "cid-src",
		CheckpointID: 2,
		OpType:       event.OpModel,
		HasWorkspace: true,
		HasRootfs:    true,
	}, []TarSection{
		{Prefix: "memory", Dir: memDir},
	}); err != nil {
		t.Fatalf("UploadSections(mem-only): %v", err)
	}

	res, found, err = backend.Restore(ctx, Target{
		TenantID:      "t-mem-only",
		ContainerID:   "cid-dst-4",
		WorkspacePath: t.TempDir(),
		RootfsPath:    t.TempDir(),
	})
	if err != nil || !found {
		t.Fatalf("Restore(mem-only) = (%+v, %v, %v)", res, found, err)
	}
	if res.HasWorkspace || res.HasRootfs {
		t.Fatalf("Restore(mem-only) reported HasWorkspace=%v HasRootfs=%v, want false/false",
			res.HasWorkspace, res.HasRootfs)
	}

	staged, found, err := backend.Stage(ctx, Target{TenantID: "t-mem-only"}, 1)
	if err != nil || !found {
		t.Fatalf("Stage(mem-only) = (%+v, %v, %v)", staged, found, err)
	}
	if staged.HasWorkspace || staged.HasRootfs || staged.WorkspaceDir != "" || staged.RootfsDir != "" {
		t.Fatalf("Stage(mem-only) = %+v, want no workspace/rootfs flags or dirs", staged)
	}
}

func TestValidateTargetSegments(t *testing.T) {
	if err := ValidateTargetSegments(Target{
		TenantID:            "tenant-1",
		AgentID:             "agt_2",
		ContainerID:         "cid.3",
		PodUID:              "uid-4",
		WorkspaceVolumeName: "workspace",
	}); err != nil {
		t.Fatalf("ValidateTargetSegments(valid): %v", err)
	}

	bad := []Target{
		{TenantID: "../evil"},
		{AgentID: "a/b"},
		{ContainerID: `a\b`},
		{PodUID: "bad\x00uid"},
		{WorkspaceVolumeName: ".."},
	}
	for _, tgt := range bad {
		if err := ValidateTargetSegments(tgt); err == nil || !strings.Contains(err.Error(), "invalid") {
			t.Errorf("ValidateTargetSegments(%+v) = %v, want invalid error", tgt, err)
		}
	}
}
