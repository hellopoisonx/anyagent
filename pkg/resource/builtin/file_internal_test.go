package builtin

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"anyagent/pkg/resource"
)

func TestReadFileDirTruncatedEntriesCount(t *testing.T) {
	orig := maxListEntries
	maxListEntries = 5
	t.Cleanup(func() { maxListEntries = orig })

	dir := t.TempDir()
	for i := 0; i < 8; i++ {
		name := filepath.Join(dir, fmt.Sprintf("f%02d.txt", i))
		if err := os.WriteFile(name, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	ctx := resource.WithWorkspace(context.Background(), dir)
	for _, raw := range []string{"file://.", "file://.?recursive=true"} {
		link, err := resource.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		res, err := (fileResolver{}).Resolve(ctx, link)
		if err != nil {
			t.Fatalf("Resolve(%q) error = %v", raw, err)
		}
		if got := res.Meta["entries"]; got != 5 {
			t.Errorf("Resolve(%q) Meta[entries] = %v, want 5 (not 6 including truncation notice)", raw, got)
		}
		if !strings.Contains(res.Content, "… listing truncated at 5 entries") {
			t.Errorf("Resolve(%q) content missing truncation notice:\n%s", raw, res.Content)
		}
	}
}

func TestReadFileContentRejectsBinary(t *testing.T) {
	dir := t.TempDir()
	binPath := filepath.Join(dir, "blob.bin")
	if err := os.WriteFile(binPath, []byte{'a', 'b', 0, 'c'}, 0o644); err != nil {
		t.Fatal(err)
	}
	ctx := resource.WithWorkspace(context.Background(), dir)
	link, err := resource.Parse("file://blob.bin")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := (fileResolver{}).Resolve(ctx, link); err == nil || !strings.Contains(err.Error(), "binary file") {
		t.Errorf("Resolve binary err = %v, want binary file error", err)
	}
}
