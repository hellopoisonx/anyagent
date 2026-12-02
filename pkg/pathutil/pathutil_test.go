package pathutil

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestContainAndDanglingSymlinks(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()

	// Normal relative file (existing and non-existing).
	got, err := Contain(root, "sub/new.txt")
	if err != nil {
		t.Fatalf("Contain non-existing relative: %v", err)
	}
	wantRoot, _ := filepath.EvalSymlinks(root)
	if want := filepath.Join(wantRoot, "sub", "new.txt"); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}

	// Traversal escape.
	if _, err := Contain(root, "../outside.txt"); !errors.Is(err, ErrOutsideRoot) {
		t.Fatalf("traversal err = %v, want ErrOutsideRoot", err)
	}

	// Escaping symlink to existing outside file.
	outFile := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(outFile, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	escLink := filepath.Join(root, "escape")
	if err := os.Symlink(outFile, escLink); err != nil {
		t.Fatal(err)
	}
	if _, err := Contain(root, "escape"); !errors.Is(err, ErrOutsideRoot) {
		t.Fatalf("escaping symlink err = %v, want ErrOutsideRoot", err)
	}

	// Dangling symlink pointing outside root must be rejected.
	dangling := filepath.Join(root, "dangling")
	if err := os.Symlink(filepath.Join(outside, "future.txt"), dangling); err != nil {
		t.Fatal(err)
	}
	if _, err := Contain(root, "dangling"); !errors.Is(err, ErrDanglingSymlink) {
		t.Fatalf("dangling symlink err = %v, want ErrDanglingSymlink", err)
	}
	if _, err := Contain(root, "dangling/child"); !errors.Is(err, ErrDanglingSymlink) {
		t.Fatalf("dangling ancestor err = %v, want ErrDanglingSymlink", err)
	}

	// NUL byte rejected.
	if _, err := Contain(root, "bad\x00name"); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("nul byte err = %v, want ErrInvalidPath", err)
	}
}

func TestContainAny(t *testing.T) {
	r1 := t.TempDir()
	r2 := t.TempDir()
	outside := t.TempDir()

	target := filepath.Join(r2, "nested", "pod")
	got, err := ContainAny(target, "", r1, r2)
	if err != nil {
		t.Fatalf("ContainAny valid: %v", err)
	}
	wantR2, _ := filepath.EvalSymlinks(r2)
	if want := filepath.Join(wantR2, "nested", "pod"); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}

	if _, err := ContainAny("relative/path", r1); !errors.Is(err, ErrInvalidPath) {
		t.Fatalf("relative err = %v, want ErrInvalidPath", err)
	}
	if _, err := ContainAny(filepath.Join(r1, "..", "etc"), r1); !errors.Is(err, ErrOutsideRoot) {
		t.Fatalf("dotdot err = %v, want ErrOutsideRoot", err)
	}
	if _, err := ContainAny(filepath.Join(outside, "x"), r1, r2); !errors.Is(err, ErrOutsideRoot) {
		t.Fatalf("outside err = %v, want ErrOutsideRoot", err)
	}

	// Dangling symlink inside r1 pointing outside.
	dangling := filepath.Join(r1, "dangling")
	if err := os.Symlink(filepath.Join(outside, "missing"), dangling); err != nil {
		t.Fatal(err)
	}
	if _, err := ContainAny(dangling, r1); !errors.Is(err, ErrDanglingSymlink) {
		t.Fatalf("dangling err = %v, want ErrDanglingSymlink", err)
	}
}
