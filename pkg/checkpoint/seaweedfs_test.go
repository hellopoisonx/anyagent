package checkpoint

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr/event"
)

func TestSeaweedRestoreTargetAndLifecycleCleanup(t *testing.T) {
	store := newTestSeaweedStore(t)

	var (
		restoreMu   sync.Mutex
		restoreArgs []string
		restoredImg string
	)
	restorer := NewRunscRestorer(RunscConfig{
		Binary:   "runsc",
		RootArgs: []string{"--root=/run/containerd/runsc/k8s.io"},
		Bundle:   "/var/run/bundle",
		Runner: func(_ context.Context, name string, args ...string) ([]byte, error) {
			if name != "runsc" {
				t.Errorf("binary = %q, want runsc", name)
			}
			var imgDir string
			for _, a := range args {
				if after, ok := strings.CutPrefix(a, "--image-path="); ok {
					imgDir = after
				}
			}
			ckptBytes, err := os.ReadFile(filepath.Join(imgDir, "checkpoint.img"))
			if err != nil {
				return nil, err
			}
			restoreMu.Lock()
			restoreArgs = append([]string(nil), args...)
			restoredImg = string(ckptBytes)
			restoreMu.Unlock()
			return []byte("restored"), nil
		},
	})
	dumper := NewRunscDumper(RunscConfig{
		WorkDir: t.TempDir(),
		Runner: func(_ context.Context, _ string, _ ...string) ([]byte, error) {
			return nil, nil
		},
	})
	backend, err := NewLocalBackend(LocalBackendConfig{
		Dumper:   dumper,
		Restorer: restorer,
		Store:    store,
	})
	if err != nil {
		t.Fatalf("NewLocalBackend: %v", err)
	}

	svc, err := NewService(Options{
		Backend: backend,
		TargetResolver: func(_ context.Context, tenantID, agentID string) (Target, error) {
			return Target{TenantID: tenantID, AgentID: agentID, ContainerID: "new-cid-" + tenantID}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer svc.Close()

	buses := bus.NewManager()
	defer buses.Close()
	svc.AttachManager(buses)
	tb := buses.Bus("tenant-r")

	ctx := context.Background()
	restoredCh := make(chan bus.Event[Restored], 2)
	if _, err := bus.Subscribe(ctx, tb, string(EventRestored), func(_ context.Context, e bus.Event[Restored]) error {
		restoredCh <- e
		return nil
	}); err != nil {
		t.Fatalf("Subscribe(EventRestored): %v", err)
	}

	// Missing checkpoint returns found=false, err=nil.
	if _, found, err := svc.RestoreTarget(ctx, Target{TenantID: "tenant-r"}); err != nil || found {
		t.Fatalf("RestoreTarget(missing) = (found=%v, err=%v), want (false, nil)", found, err)
	}

	// Upload a checkpoint directory, then restore by tenantID only (agentID="").
	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "checkpoint.img"), []byte("live-kernel-image"), 0o600); err != nil {
		t.Fatalf("write checkpoint.img: %v", err)
	}
	if _, err := store.UploadSections(ctx, UploadMeta{
		TenantID:     "tenant-r",
		AgentID:      "agt-99",
		ContainerID:  "old-cid-tenant-r",
		CheckpointID: 7,
		OpType:       event.OpUser,
	}, []TarSection{{Prefix: "memory", Dir: srcDir}}); err != nil {
		t.Fatalf("UploadSections: %v", err)
	}

	res, found, err := svc.RestoreTarget(ctx, Target{TenantID: "tenant-r"})
	if err != nil || !found {
		t.Fatalf("RestoreTarget = (found=%v, err=%v), want (true, nil)", found, err)
	}
	if res.CheckpointID != 7 || res.ContainerID != "new-cid-tenant-r" || res.OpType != event.OpUser {
		t.Errorf("Restored = %+v", res)
	}

	restoreMu.Lock()
	gotArgs := restoreArgs
	gotImg := restoredImg
	restoreMu.Unlock()
	if gotImg != "live-kernel-image" {
		t.Errorf("restored checkpoint.img = %q, want live-kernel-image", gotImg)
	}
	for _, want := range []string{"--root=/run/containerd/runsc/k8s.io", "restore", "--detach", "--bundle=/var/run/bundle", "new-cid-tenant-r"} {
		if !slices.Contains(gotArgs, want) {
			t.Errorf("restore args %v missing %q", gotArgs, want)
		}
	}

	select {
	case ev := <-restoredCh:
		if ev.AgentID != "agt-99" || ev.Payload.CheckpointID != 7 {
			t.Errorf("EventRestored = %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for EventRestored")
	}

	// Closing the tenant cleans up retained unsub/bus state without racing.
	buses.CloseTenant("tenant-r")
	if svc.tenantBus("tenant-r") != nil {
		t.Fatal("tenant bus remained registered after CloseTenant")
	}
}

func TestSeaweedUploadEarlyHTTPErrorDoesNotLeakPipe(t *testing.T) {
	// Server responds immediately with 507 without draining the request body.
	weed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "storage full", http.StatusInsufficientStorage)
	}))
	defer weed.Close()

	store, err := NewSeaweedStore(SeaweedConfig{FilerURL: weed.URL})
	if err != nil {
		t.Fatalf("NewSeaweedStore: %v", err)
	}

	// Large incompressible-ish payload guarantees archiveSectionsTarGZ blocks on io.Pipe unless pr is closed.
	srcDir := t.TempDir()
	large := make([]byte, 512*1024)
	for i := range large {
		large[i] = byte((i*31 + i/7) & 0xff)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "pages.img"), large, 0o600); err != nil {
		t.Fatal(err)
	}

	before := runtime.NumGoroutine()
	_, err = store.UploadSections(context.Background(), UploadMeta{
		TenantID:     "t-leak",
		AgentID:      "agt-1",
		ContainerID:  "cid-1",
		CheckpointID: 1,
		OpType:       event.OpUser,
	}, []TarSection{{Prefix: "memory", Dir: srcDir}})
	if err == nil {
		t.Fatal("expected error on 507 response")
	}

	// Allow HTTP transport goroutines to settle and ensure no archive writer goroutine remains stuck.
	weed.CloseClientConnections()
	waitForCondition(t, 2*time.Second, "pipe writer goroutine exit", func() bool {
		return runtime.NumGoroutine() <= before+2
	})
}
