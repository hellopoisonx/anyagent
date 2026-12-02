package worker

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"anyagent/pkg/bus"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func TestWorkerWorkspaceContainment(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "allowed")
	outside := filepath.Join(base, "outside")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatal(err)
	}
	fileInRoot := filepath.Join(root, "not-a-dir")
	if err := os.WriteFile(fileInRoot, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	escapeLink := filepath.Join(root, "escape")
	if err := os.Symlink(outside, escapeLink); err != nil {
		t.Fatal(err)
	}
	danglingLink := filepath.Join(root, "dangling")
	if err := os.Symlink(filepath.Join(outside, "nonexistent"), danglingLink); err != nil {
		t.Fatal(err)
	}

	b := bus.New()
	defer b.Close()
	attachTenantT(t, "t-ws", b, WithWorkspaceRoot(root))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Empty workspace defaults to root.
	defSess, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, b, rpc.EventSessionCreate, webproto.SessionCreateRequest{
		Adapter: "openai", Model: "m", APIKey: "k",
	})
	if err != nil {
		t.Fatalf("default workspace create err = %v", err)
	}
	realRoot, _ := filepath.EvalSymlinks(root)
	if defSess.Workspace != realRoot {
		t.Fatalf("default workspace = %q, want %q", defSess.Workspace, realRoot)
	}

	// Subdirectory inside root succeeds.
	subSess, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, b, rpc.EventSessionCreate, webproto.SessionCreateRequest{
		Adapter: "openai", Model: "m", APIKey: "k", Workspace: "proj/sub",
	})
	if err != nil {
		t.Fatalf("subdir workspace create err = %v", err)
	}
	wantSub := filepath.Join(realRoot, "proj", "sub")
	if subSess.Workspace != wantSub {
		t.Fatalf("subdir workspace = %q, want %q", subSess.Workspace, wantSub)
	}

	// Escapes and invalid paths must all fail 400 without creating anything outside root.
	outsideChild := filepath.Join(outside, "should-not-be-created")
	for _, bad := range []string{
		"../outside",
		outside,
		"escape",
		"escape/should-not-be-created",
		"dangling/child",
		"not-a-dir",
		"bad\x00path",
	} {
		_, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](ctx, b, rpc.EventSessionCreate, webproto.SessionCreateRequest{
			Adapter: "openai", Model: "m", APIKey: "k", Workspace: bad,
		})
		var se *rpc.StatusError
		if !errors.As(err, &se) || se.Status != http.StatusBadRequest {
			t.Fatalf("workspace %q err = %#v, want 400", bad, err)
		}
	}
	if _, err := os.Stat(outsideChild); !os.IsNotExist(err) {
		t.Fatalf("symlink escape created directory outside root: %s", outsideChild)
	}
}
