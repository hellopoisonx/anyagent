package checkpoint

import (
	"archive/tar"
	"bufio"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"anyagent/pkg/pathutil"
)

func archiveSectionsTarGZ(ctx context.Context, dst io.Writer, sections []TarSection) error {
	gz := gzip.NewWriter(dst)
	tw := tar.NewWriter(gz)

	for _, sec := range sections {
		if strings.TrimSpace(sec.Dir) == "" {
			continue
		}
		prefix := strings.Trim(filepath.ToSlash(sec.Prefix), "/")
		if prefix != "" {
			if err := tw.WriteHeader(&tar.Header{
				Name:     prefix + "/",
				Typeflag: tar.TypeDir,
				Mode:     0o755,
			}); err != nil {
				_ = tw.Close()
				_ = gz.Close()
				return err
			}
		}
		walkErr := filepath.WalkDir(sec.Dir, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			rel, err := filepath.Rel(sec.Dir, path)
			if err != nil {
				return err
			}
			if rel == "." {
				return nil
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			var link string
			if info.Mode()&os.ModeSymlink != 0 {
				link, err = os.Readlink(path)
				if err != nil {
					return err
				}
			}
			hdr, err := tar.FileInfoHeader(info, link)
			if err != nil {
				return err
			}
			name := filepath.ToSlash(rel)
			if prefix != "" {
				name = prefix + "/" + name
			}
			if d.IsDir() && !strings.HasSuffix(name, "/") {
				name += "/"
			}
			hdr.Name = name
			if err := tw.WriteHeader(hdr); err != nil {
				return err
			}
			if !info.Mode().IsRegular() {
				return nil
			}
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			_, copyErr := io.Copy(tw, f)
			closeErr := f.Close()
			if copyErr != nil {
				return copyErr
			}
			return closeErr
		})
		if walkErr != nil {
			_ = tw.Close()
			_ = gz.Close()
			return walkErr
		}
	}
	if err := tw.Close(); err != nil {
		_ = gz.Close()
		return err
	}
	return gz.Close()
}

const maxSymlinkDepth = 40

// extractTarGZ unpacks a gzip-compressed tar stream into dstDir, rejecting
// path traversal and symlink or symlink-chain escape entries.
func extractTarGZ(ctx context.Context, src io.Reader, dstDir string) error {
	root, err := prepareCanonicalRoot(dstDir, "create extract dir")
	if err != nil {
		return err
	}
	gz, err := gzip.NewReader(src)
	if err != nil {
		return fmt.Errorf("checkpoint: open gzip stream: %w", err)
	}
	defer gz.Close()

	var createdLinks []string
	tr := tar.NewReader(gz)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("checkpoint: read tar entry: %w", err)
		}
		if strings.HasPrefix(hdr.Name, "/") || strings.HasPrefix(hdr.Name, `\`) {
			return fmt.Errorf("checkpoint: unsafe absolute tar path %q", hdr.Name)
		}
		clean := filepath.Clean(filepath.FromSlash(hdr.Name))
		if clean == "." || clean == "" {
			continue
		}
		if clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
			return fmt.Errorf("checkpoint: unsafe tar path %q", hdr.Name)
		}
		if !pathutil.IsWithin(root, filepath.Join(root, clean)) {
			return fmt.Errorf("checkpoint: tar path escapes destination %q", hdr.Name)
		}
		realParent, err := resolveRelativeWithinRoot(root, root, filepath.Dir(clean), 0)
		if err != nil {
			return fmt.Errorf("checkpoint: tar path %q has unsafe ancestor: %w", hdr.Name, err)
		}
		target := filepath.Join(realParent, filepath.Base(clean))
		if !pathutil.IsWithin(root, target) {
			return fmt.Errorf("checkpoint: tar path escapes destination %q", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := rejectExistingSymlink(target, hdr.Name); err != nil {
				return err
			}
			if err := os.MkdirAll(target, normalizeDirMode(fs.FileMode(hdr.Mode)&0o777)); err != nil {
				return err
			}
		case tar.TypeSymlink:
			if err := createValidatedSymlink(root, target, hdr.Linkname); err != nil {
				return err
			}
			createdLinks = append(createdLinks, target)
		case tar.TypeReg, tar.TypeRegA:
			if err := rejectExistingSymlink(target, hdr.Name); err != nil {
				return err
			}
			mode := fs.FileMode(hdr.Mode) & 0o777
			if mode == 0 {
				mode = 0o600
			}
			if err := writeRegularFile(target, tr, mode); err != nil {
				return err
			}
		}
	}
	// Re-verify created symlinks after all entries are unpacked so out-of-order
	// symlink chains cannot resolve outside root once intermediate links appear.
	return verifyCreatedSymlinks(root, createdLinks)
}

func syncDir(ctx context.Context, srcDir, dstDir string) error {
	fi, err := os.Stat(srcDir)
	if err != nil {
		return fmt.Errorf("checkpoint: stat sync source %q: %w", srcDir, err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("checkpoint: sync source %q is not a directory", srcDir)
	}
	root, err := prepareCanonicalRoot(dstDir, fmt.Sprintf("create sync destination %q", dstDir))
	if err != nil {
		return err
	}
	existing, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, entry := range existing {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := os.RemoveAll(filepath.Join(root, entry.Name())); err != nil {
			return err
		}
	}
	var createdLinks []string
	err = filepath.WalkDir(srcDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil || rel == "." {
			return err
		}
		realParent, err := resolveRelativeWithinRoot(root, root, filepath.Dir(rel), 0)
		if err != nil {
			return err
		}
		target := filepath.Join(realParent, filepath.Base(rel))
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			if err := createValidatedSymlink(root, target, link); err != nil {
				return err
			}
			createdLinks = append(createdLinks, target)
			return nil
		}
		if d.IsDir() {
			if err := rejectExistingSymlink(target, rel); err != nil {
				return err
			}
			return os.MkdirAll(target, normalizeDirMode(info.Mode().Perm()))
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		if err := rejectExistingSymlink(target, rel); err != nil {
			return err
		}
		src, err := os.Open(path)
		if err != nil {
			return err
		}
		writeErr := writeRegularFile(target, src, info.Mode().Perm())
		closeErr := src.Close()
		if writeErr != nil {
			return writeErr
		}
		return closeErr
	})
	if err != nil {
		return err
	}
	return verifyCreatedSymlinks(root, createdLinks)
}

func prepareCanonicalRoot(dstDir, errLabel string) (string, error) {
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return "", fmt.Errorf("checkpoint: %s: %w", errLabel, err)
	}
	absDst, err := filepath.Abs(dstDir)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(absDst)
}

func rejectExistingSymlink(target, rawName string) error {
	if fi, err := os.Lstat(target); err == nil && fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("checkpoint: refusing to write %q through existing symlink", rawName)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func verifyCreatedSymlinks(root string, links []string) error {
	for _, linkPath := range links {
		linkTarget, err := os.Readlink(linkPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		if err := validateSymlinkTarget(root, linkPath, linkTarget); err != nil {
			return err
		}
	}
	return nil
}

func normalizeDirMode(mode fs.FileMode) fs.FileMode {
	if mode == 0 {
		return 0o755
	}
	return mode
}

func writeRegularFile(target string, src io.Reader, mode fs.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	dst, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(dst, src)
	closeErr := dst.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

func createValidatedSymlink(absRoot, linkPath, linkTarget string) error {
	if err := validateSymlinkTarget(absRoot, linkPath, linkTarget); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(linkPath), 0o755); err != nil {
		return err
	}
	_ = os.Remove(linkPath)
	return os.Symlink(linkTarget, linkPath)
}

func validateSymlinkTarget(absRoot, linkPath, linkTarget string) error {
	_, err := resolveRelativeWithinRoot(absRoot, filepath.Dir(linkPath), linkTarget, 0)
	return err
}

// resolveRelativeWithinRoot resolves relPath starting at baseDir segment by
// segment, following existing symlinks (including dangling ones) up to
// maxSymlinkDepth hops while ensuring the path never escapes root.
func resolveRelativeWithinRoot(root, baseDir, relPath string, depth int) (string, error) {
	if depth > maxSymlinkDepth {
		return "", fmt.Errorf("checkpoint: symlink chain too deep resolving %q", relPath)
	}
	if filepath.IsAbs(relPath) || strings.HasPrefix(relPath, `\`) {
		return "", fmt.Errorf("checkpoint: unsafe absolute symlink target %q", relPath)
	}
	cur := baseDir
	for seg := range strings.SplitSeq(filepath.ToSlash(relPath), "/") {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			if cur == root {
				return "", fmt.Errorf("checkpoint: symlink target %q escapes destination", relPath)
			}
			cur = filepath.Dir(cur)
			if !pathutil.IsWithin(root, cur) {
				return "", fmt.Errorf("checkpoint: symlink target %q escapes destination", relPath)
			}
			continue
		}
		next := filepath.Join(cur, seg)
		if !pathutil.IsWithin(root, next) {
			return "", fmt.Errorf("checkpoint: symlink target %q escapes destination", relPath)
		}
		fi, err := os.Lstat(next)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				cur = next
				continue
			}
			return "", err
		}
		if fi.Mode()&os.ModeSymlink != 0 {
			link, err := os.Readlink(next)
			if err != nil {
				return "", err
			}
			resolved, err := resolveRelativeWithinRoot(root, cur, link, depth+1)
			if err != nil {
				return "", err
			}
			cur = resolved
			continue
		}
		cur = next
	}
	if !pathutil.IsWithin(root, cur) {
		return "", fmt.Errorf("checkpoint: symlink target %q escapes destination", relPath)
	}
	return cur, nil
}

func existingDir(path string) string {
	if path == "" {
		return ""
	}
	if fi, err := os.Stat(path); err == nil && fi.IsDir() {
		return path
	}
	return ""
}

func discoverOverlayUpperDir(mountPoint string) string {
	if strings.TrimSpace(mountPoint) == "" {
		return ""
	}
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return ""
	}
	defer f.Close()
	return parseOverlayUpperDir(f, mountPoint)
}

func parseOverlayUpperDir(r io.Reader, mountPoint string) string {
	want := filepath.Clean(mountPoint)
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		before, after, ok := strings.Cut(line, " - ")
		if !ok {
			continue
		}
		pre := strings.Fields(before)
		post := strings.Fields(after)
		if len(pre) < 5 || len(post) < 3 {
			continue
		}
		if filepath.Clean(pre[4]) != want || post[0] != "overlay" {
			continue
		}
		for opt := range strings.SplitSeq(post[2], ",") {
			if dir, ok := strings.CutPrefix(opt, "upperdir="); ok && dir != "" {
				return dir
			}
		}
	}
	return ""
}
