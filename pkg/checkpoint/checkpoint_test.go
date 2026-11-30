package checkpoint

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"anyagent/pkg/agent"
	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr"
)

func TestCheckpointServiceEndToEndAndCoalescing(t *testing.T) {
	var (
		uploadsMu sync.Mutex
		uploads   = map[string][]byte{}
	)
	weed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		uploadsMu.Lock()
		uploads[r.URL.Path] = data
		uploadsMu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	defer weed.Close()

	var (
		callsMu   sync.Mutex
		runscArgs [][]string
		imageDirs []string
		gateFirst = make(chan struct{})
		hitFirst  = make(chan struct{})
		firstOnce sync.Once
	)

	dumper := NewRunscDumper(RunscConfig{
		Binary:      "runsc",
		RootArgs:    []string{"--root=/run/containerd/runsc/k8s.io"},
		WorkDir:     t.TempDir(),
		Compression: "none",
		Runner: func(_ context.Context, name string, args ...string) ([]byte, error) {
			if name != "runsc" {
				t.Errorf("binary = %q, want runsc", name)
			}
			firstOnce.Do(func() {
				close(hitFirst)
				<-gateFirst
			})
			var imgDir string
			for _, a := range args {
				if after, ok := strings.CutPrefix(a, "--image-path="); ok {
					imgDir = after
				}
			}
			if err := os.MkdirAll(imgDir, 0o755); err != nil {
				return nil, err
			}
			if err := os.WriteFile(filepath.Join(imgDir, "checkpoint.img"), []byte("kernel-state"), 0o600); err != nil {
				return nil, err
			}
			if err := os.WriteFile(filepath.Join(imgDir, "pages.img"), []byte("non-zero-pages"), 0o600); err != nil {
				return nil, err
			}
			callsMu.Lock()
			runscArgs = append(runscArgs, append([]string(nil), args...))
			imageDirs = append(imageDirs, imgDir)
			callsMu.Unlock()
			return []byte("ok"), nil
		},
	})

	uploader, err := NewSeaweedUploader(SeaweedConfig{
		FilerURL: weed.URL,
		Prefix:   "/anyagent-ckpts",
	})
	if err != nil {
		t.Fatalf("NewSeaweedUploader: %v", err)
	}

	svc, err := NewService(Options{
		Dumper:   dumper,
		Uploader: uploader,
		Resolver: func(_ context.Context, tenantID, _ string) (string, error) {
			return "gvisor-sandbox-" + tenantID, nil
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer svc.Close()

	buses := bus.NewManager()
	defer buses.Close()
	svc.AttachManager(buses)

	tb := buses.Bus("acme")
	storedCh := make(chan bus.Event[Stored], 8)
	bus.Subscribe(tb, string(EventStored), func(_ context.Context, e bus.Event[Stored]) error {
		storedCh <- e
		return nil
	})

	ag := agent.New("acme", "agt-1", tb)
	tr := ctxmgr.NewTrack(tb, "agt-1")

	ctx := context.Background()
	if err := ag.EmitInstructions(ctx, "base rules"); err != nil {
		t.Fatalf("EmitInstructions: %v", err)
	}

	// Wait until checkpoint #1 enters runsc, then fire 3 more context events
	// while #1 is in flight so they coalesce into a single follow-up (#4).
	select {
	case <-hitFirst:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first runsc invocation")
	}

	for _, msg := range []string{"u1", "u2", "u3"} {
		if err := ag.EmitUserInput(ctx, msg); err != nil {
			t.Fatalf("EmitUserInput(%q): %v", msg, err)
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(tr.Path()) < 4 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	// Give EventContextCheckpointed #2..#4 a brief moment to coalesce into pending.
	time.Sleep(25 * time.Millisecond)
	close(gateFirst)

	var stored []Stored
	for range 2 {
		select {
		case ev := <-storedCh:
			stored = append(stored, ev.Payload)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for stored checkpoints; got %+v", stored)
		}
	}

	if stored[0].CheckpointID != 1 || stored[1].CheckpointID != 4 {
		t.Fatalf("stored CheckpointIDs = [%d, %d], want [1, 4] (intermediate burst coalesced)",
			stored[0].CheckpointID, stored[1].CheckpointID)
	}

	callsMu.Lock()
	if len(runscArgs) != 2 {
		t.Fatalf("runsc call count = %d, want 2", len(runscArgs))
	}
	if imageDirs[0] == imageDirs[1] {
		t.Errorf("runsc reused --image-path %q across checkpoints", imageDirs[0])
	}
	for i, args := range runscArgs {
		for _, wantFlag := range []string{
			"--root=/run/containerd/runsc/k8s.io",
			"checkpoint",
			"--leave-running",
			"--exclude-committed-zero-pages",
			"--compression=none",
			"gvisor-sandbox-acme",
		} {
			if !slices.Contains(args, wantFlag) {
				t.Errorf("runsc call %d args %v missing %q", i, args, wantFlag)
			}
		}
	}
	callsMu.Unlock()

	uploadsMu.Lock()
	rawTar := uploads["/anyagent-ckpts/acme/agt-1/ckpt-000004.tar.gz"]
	rawLatest := uploads["/anyagent-ckpts/acme/agt-1/latest.json"]
	uploadsMu.Unlock()

	if len(rawTar) == 0 {
		t.Fatal("missing uploaded ckpt-000004.tar.gz in SeaweedFS")
	}
	files := readTarGZ(t, rawTar)
	if string(files["checkpoint.img"]) != "kernel-state" || string(files["pages.img"]) != "non-zero-pages" {
		t.Fatalf("tar.gz entries = %v, want checkpoint.img and pages.img", files)
	}

	var latest LatestManifest
	if err := json.Unmarshal(rawLatest, &latest); err != nil {
		t.Fatalf("decode latest.json: %v", err)
	}
	if latest.CheckpointID != 4 || latest.ContainerID != "gvisor-sandbox-acme" {
		t.Errorf("latest.json = %+v, want checkpoint 4 for gvisor-sandbox-acme", latest)
	}
}

func readTarGZ(t *testing.T, data []byte) map[string][]byte {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	out := map[string][]byte{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("tar.Next: %v", err)
		}
		b, err := io.ReadAll(tr)
		if err != nil {
			t.Fatalf("read tar entry %s: %v", hdr.Name, err)
		}
		out[hdr.Name] = b
	}
}

func TestSeaweedRestoreLatestAndExtractSafety(t *testing.T) {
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
	defer weed.Close()

	store, err := NewSeaweedUploader(SeaweedConfig{
		FilerURL: weed.URL,
		Prefix:   "/ckpts",
		WorkDir:  t.TempDir(),
	})
	if err != nil {
		t.Fatalf("NewSeaweedUploader: %v", err)
	}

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
		Runner: func(_ context.Context, _ string, args ...string) ([]byte, error) {
			return nil, nil
		},
	})

	svc, err := NewService(Options{
		Dumper:     dumper,
		Uploader:   store,
		Downloader: store,
		Restorer:   restorer,
		Resolver: func(_ context.Context, tenantID, _ string) (string, error) {
			return "new-cid-" + tenantID, nil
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

	restoredCh := make(chan bus.Event[Restored], 2)
	bus.Subscribe(tb, string(EventRestored), func(_ context.Context, e bus.Event[Restored]) error {
		restoredCh <- e
		return nil
	})

	ctx := context.Background()
	// Missing checkpoint returns found=false, err=nil.
	if _, found, err := svc.RestoreLatest(ctx, "tenant-r", "", ""); err != nil || found {
		t.Fatalf("RestoreLatest(missing) = (found=%v, err=%v), want (false, nil)", found, err)
	}

	// Upload a checkpoint directory, then restore by tenantID only (agentID="").
	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "checkpoint.img"), []byte("live-kernel-image"), 0o600); err != nil {
		t.Fatalf("write checkpoint.img: %v", err)
	}
	if _, err := store.UploadDir(ctx, UploadMeta{
		TenantID:     "tenant-r",
		AgentID:      "agt-99",
		ContainerID:  "old-cid-tenant-r",
		CheckpointID: 7,
		OpType:       "user",
	}, srcDir); err != nil {
		t.Fatalf("UploadDir: %v", err)
	}

	res, found, err := svc.RestoreLatest(ctx, "tenant-r", "", "")
	if err != nil || !found {
		t.Fatalf("RestoreLatest = (found=%v, err=%v), want (true, nil)", found, err)
	}
	if res.CheckpointID != 7 || res.ContainerID != "new-cid-tenant-r" {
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

	// Path traversal in tar archive must be rejected.
	var evilBuf bytes.Buffer
	gz := gzip.NewWriter(&evilBuf)
	tw := tar.NewWriter(gz)
	_ = tw.WriteHeader(&tar.Header{Name: "../escape.txt", Mode: 0o600, Size: 3})
	_, _ = tw.Write([]byte("bad"))
	_ = tw.Close()
	_ = gz.Close()
	if err := ExtractTarGZ(ctx, &evilBuf, t.TempDir()); err == nil {
		t.Fatal("ExtractTarGZ accepted path traversal ../escape.txt")
	}
}
