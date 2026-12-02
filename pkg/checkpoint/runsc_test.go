package checkpoint

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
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

	// Non-directory imageDir must return a clean error without nil %w formatting.
	regFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(regFile, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := restorer.Restore(ctx, "cid-1", regFile); err == nil || strings.Contains(err.Error(), "%!w") {
		t.Fatalf("Restore(file) err = %v, want clean non-dir error", err)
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
