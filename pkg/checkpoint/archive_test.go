package checkpoint

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type tarTestEntry struct {
	name     string
	typeflag byte
	linkname string
	body     string
	mode     int64
}

func buildTarGZ(t *testing.T, entries []tarTestEntry) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		mode := e.mode
		if mode == 0 {
			switch e.typeflag {
			case tar.TypeDir:
				mode = 0o755
			case tar.TypeSymlink:
				mode = 0o777
			default:
				mode = 0o600
			}
		}
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: tf,
			Linkname: e.linkname,
			Mode:     mode,
			Size:     int64(len(e.body)),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("WriteHeader(%s): %v", e.name, err)
		}
		if tf == tar.TypeReg || tf == tar.TypeRegA {
			if _, err := tw.Write([]byte(e.body)); err != nil {
				t.Fatalf("Write(%s): %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("tar.Close: %v", err)
	}
	if err := gz.Close(); err != nil {
		t.Fatalf("gzip.Close: %v", err)
	}
	return &buf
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
	err := archiveSectionsTarGZ(ctx, &buf, []TarSection{
		{Prefix: "memory", Dir: memDir},
		{Prefix: "workspace", Dir: wsDir},
		{Prefix: "rootfs", Dir: rootfsDir},
	})
	if err != nil {
		t.Fatalf("archiveSectionsTarGZ: %v", err)
	}

	extracted := t.TempDir()
	if err := extractTarGZ(ctx, &buf, extracted); err != nil {
		t.Fatalf("extractTarGZ: %v", err)
	}
	linkTarget, err := os.Readlink(filepath.Join(extracted, "workspace", "latest.go"))
	if err != nil || linkTarget != "sub/app.go" {
		t.Fatalf("extracted symlink = (%q, %v), want sub/app.go", linkTarget, err)
	}

	dstWS := t.TempDir()
	if err := os.WriteFile(filepath.Join(dstWS, "stale.tmp"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := syncDir(ctx, filepath.Join(extracted, "workspace"), dstWS); err != nil {
		t.Fatalf("syncDir: %v", err)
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

	// Non-dir source to syncDir must not wrap nil error.
	if err := syncDir(ctx, filepath.Join(dstWS, "sub", "app.go"), t.TempDir()); err == nil || strings.Contains(err.Error(), "%!w") {
		t.Fatalf("syncDir(file) err = %v, want clean non-dir error", err)
	}

	// Path traversal in tar archive must be rejected.
	evilBuf := buildTarGZ(t, []tarTestEntry{
		{name: "../escape.txt", typeflag: tar.TypeReg, body: "bad"},
	})
	if err := extractTarGZ(ctx, evilBuf, t.TempDir()); err == nil {
		t.Fatal("extractTarGZ accepted path traversal ../escape.txt")
	}

	for _, badLink := range []string{"/etc/passwd", "../../escape"} {
		badBuf := buildTarGZ(t, []tarTestEntry{
			{name: "workspace/evil", typeflag: tar.TypeSymlink, linkname: badLink},
		})
		if err := extractTarGZ(ctx, badBuf, t.TempDir()); err == nil {
			t.Fatalf("extractTarGZ accepted unsafe symlink target %q", badLink)
		}
	}

	mountinfo := strings.Join([]string{
		"100 1 0:45 / /run/containerd/io.containerd.runtime.v2.task/k8s.io/other/rootfs rw - tmpfs tmpfs rw",
		"101 1 0:46 / /run/containerd/io.containerd.runtime.v2.task/k8s.io/cid-9/rootfs rw,relatime - overlay overlay rw,lowerdir=/lower,upperdir=/var/lib/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots/42/fs,workdir=/work",
	}, "\n")
	gotUpper := parseOverlayUpperDir(strings.NewReader(mountinfo), "/run/containerd/io.containerd.runtime.v2.task/k8s.io/cid-9/rootfs")
	wantUpper := "/var/lib/containerd/io.containerd.snapshotter.v1.overlayfs/snapshots/42/fs"
	if gotUpper != wantUpper {
		t.Fatalf("parseOverlayUpperDir = %q, want %q", gotUpper, wantUpper)
	}
}

func TestExtractTarGZSymlinkChainEscapes(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name    string
		entries []tarTestEntry
	}{
		{
			name: "two-hop symlink chain via parent symlink",
			entries: []tarTestEntry{
				{name: "a/", typeflag: tar.TypeDir},
				{name: "a/b", typeflag: tar.TypeSymlink, linkname: ".."},
				{name: "a/b/c", typeflag: tar.TypeSymlink, linkname: ".."},
				{name: "c/pwned.txt", typeflag: tar.TypeReg, body: "escaped"},
			},
		},
		{
			name: "lexical cancellation symlink chain b/..",
			entries: []tarTestEntry{
				{name: "a/", typeflag: tar.TypeDir},
				{name: "a/b", typeflag: tar.TypeSymlink, linkname: ".."},
				{name: "a/c", typeflag: tar.TypeSymlink, linkname: "b/.."},
				{name: "a/c/pwned.txt", typeflag: tar.TypeReg, body: "escaped"},
			},
		},
		{
			name: "out-of-order symlink chain without file write",
			entries: []tarTestEntry{
				{name: "a/", typeflag: tar.TypeDir},
				{name: "a/c", typeflag: tar.TypeSymlink, linkname: "b/.."},
				{name: "a/b", typeflag: tar.TypeSymlink, linkname: ".."},
			},
		},
		{
			name: "out-of-order symlink chain with file write",
			entries: []tarTestEntry{
				{name: "a/", typeflag: tar.TypeDir},
				{name: "a/c", typeflag: tar.TypeSymlink, linkname: "b/.."},
				{name: "a/b", typeflag: tar.TypeSymlink, linkname: ".."},
				{name: "a/c/pwned.txt", typeflag: tar.TypeReg, body: "escaped"},
			},
		},
		{
			name: "regular file through existing symlink",
			entries: []tarTestEntry{
				{name: "workspace/target.txt", typeflag: tar.TypeReg, body: "orig"},
				{name: "workspace/link", typeflag: tar.TypeSymlink, linkname: "target.txt"},
				{name: "workspace/link", typeflag: tar.TypeReg, body: "overwrite"},
			},
		},
		{
			name: "symlink loop",
			entries: []tarTestEntry{
				{name: "a", typeflag: tar.TypeSymlink, linkname: "b"},
				{name: "b", typeflag: tar.TypeSymlink, linkname: "a"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parent := t.TempDir()
			dst := filepath.Join(parent, "dst")
			buf := buildTarGZ(t, tc.entries)
			if err := extractTarGZ(ctx, buf, dst); err == nil {
				t.Fatalf("extractTarGZ accepted %s", tc.name)
			}
			if _, err := os.Stat(filepath.Join(parent, "pwned.txt")); !os.IsNotExist(err) {
				t.Fatalf("escape file created outside dst: %v", err)
			}
		})
	}

	// Pre-existing escaping symlink inside dstDir must block dirs, files, and symlinks under it.
	t.Run("pre-existing escaping ancestor symlink", func(t *testing.T) {
		outside := t.TempDir()
		for _, tc := range []struct {
			name  string
			entry tarTestEntry
		}{
			{"file", tarTestEntry{name: "pre/pwned.txt", typeflag: tar.TypeReg, body: "escaped"}},
			{"dir", tarTestEntry{name: "pre/sub/", typeflag: tar.TypeDir}},
			{"symlink", tarTestEntry{name: "pre/link", typeflag: tar.TypeSymlink, linkname: "other"}},
		} {
			dst := t.TempDir()
			if err := os.Symlink(outside, filepath.Join(dst, "pre")); err != nil {
				t.Fatal(err)
			}
			buf := buildTarGZ(t, []tarTestEntry{tc.entry})
			if err := extractTarGZ(ctx, buf, dst); err == nil {
				t.Errorf("%s: extractTarGZ traversed pre-existing escaping symlink", tc.name)
			}
			if _, err := os.Stat(filepath.Join(outside, "pwned.txt")); !os.IsNotExist(err) {
				t.Errorf("%s: wrote pwned.txt outside dst", tc.name)
			}
		}
	})

	// Legitimate internal relative symlinks (including internal dangling ones) must succeed.
	t.Run("legitimate internal relative symlinks", func(t *testing.T) {
		dst := t.TempDir()
		buf := buildTarGZ(t, []tarTestEntry{
			{name: "workspace/sub/file.txt", typeflag: tar.TypeReg, body: "ok"},
			{name: "workspace/a/b", typeflag: tar.TypeSymlink, linkname: "../sub/file.txt"},
			{name: "workspace/dangling", typeflag: tar.TypeSymlink, linkname: "sub/missing.txt"},
		})
		if err := extractTarGZ(ctx, buf, dst); err != nil {
			t.Fatalf("extractTarGZ rejected legitimate symlinks: %v", err)
		}
		got, err := os.ReadFile(filepath.Join(dst, "workspace", "a", "b"))
		if err != nil || string(got) != "ok" {
			t.Fatalf("reading symlink workspace/a/b = (%q, %v), want ok", got, err)
		}
	})
}
