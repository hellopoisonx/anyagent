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
	"os/exec"
	"path/filepath"
	"strings"
)

// CommandRunner executes a host command and returns combined output.
type CommandRunner func(ctx context.Context, name string, args ...string) ([]byte, error)

type RunscConfig struct {
	Binary          string
	RootArgs        []string
	WorkDir         string
	Compression     string
	Bundle          string
	BundleRoot      string
	ReplaceExisting bool
	Runner          CommandRunner
}

func normalizeRunscConfig(cfg RunscConfig) (RunscConfig, CommandRunner) {
	if cfg.Binary == "" {
		cfg.Binary = "runsc"
	}
	r := cfg.Runner
	if r == nil {
		r = func(ctx context.Context, name string, args ...string) ([]byte, error) {
			return exec.CommandContext(ctx, name, args...).CombinedOutput()
		}
	}
	return cfg, r
}

// RunscDumper snapshots a running gVisor container via `runsc checkpoint`
// with --leave-running and --exclude-committed-zero-pages enabled.
type RunscDumper struct {
	cfg    RunscConfig
	runner CommandRunner
}

func NewRunscDumper(cfg RunscConfig) *RunscDumper {
	cfg, r := normalizeRunscConfig(cfg)
	return &RunscDumper{cfg: cfg, runner: r}
}

// RunscRestorer restores a gVisor container from a checkpoint image directory
// via `runsc restore --image-path=... --detach`.
type RunscRestorer struct {
	cfg    RunscConfig
	runner CommandRunner
}

func NewRunscRestorer(cfg RunscConfig) *RunscRestorer {
	cfg, r := normalizeRunscConfig(cfg)
	return &RunscRestorer{cfg: cfg, runner: r}
}

func resolveMemoryImageDir(imageDir string) string {
	nested := filepath.Join(imageDir, "memory")
	if fi, err := os.Stat(nested); err == nil && fi.IsDir() {
		return nested
	}
	return imageDir
}

func (r *RunscRestorer) resolveBundle(containerID string) (string, error) {
	if r.cfg.Bundle != "" {
		return r.cfg.Bundle, nil
	}
	if r.cfg.BundleRoot == "" {
		return "", nil
	}
	bundle := filepath.Join(r.cfg.BundleRoot, containerID)
	cfgPath := filepath.Join(bundle, "config.json")
	if _, err := os.Stat(cfgPath); err != nil {
		return "", fmt.Errorf("checkpoint: OCI bundle config missing at %s: %w", cfgPath, err)
	}
	return bundle, nil
}

func (r *RunscRestorer) runscArgs(sub ...string) []string {
	args := make([]string, 0, len(r.cfg.RootArgs)+len(sub))
	args = append(args, r.cfg.RootArgs...)
	return append(args, sub...)
}

func (r *RunscRestorer) Restore(ctx context.Context, containerID, imageDir string) error {
	if strings.TrimSpace(containerID) == "" {
		return errors.New("checkpoint: empty containerID")
	}
	if strings.TrimSpace(imageDir) == "" {
		return errors.New("checkpoint: empty imageDir")
	}
	fi, err := os.Stat(imageDir)
	if err != nil || !fi.IsDir() {
		return fmt.Errorf("checkpoint: invalid imageDir %q: %w", imageDir, err)
	}
	memDir := resolveMemoryImageDir(imageDir)
	bundle, err := r.resolveBundle(containerID)
	if err != nil {
		return err
	}

	if r.cfg.ReplaceExisting {
		if bundle == "" {
			return errors.New("checkpoint: ReplaceExisting requires Bundle or BundleRoot")
		}
		if _, stateErr := r.runner(ctx, r.cfg.Binary, r.runscArgs("state", containerID)...); stateErr == nil {
			_, _ = r.runner(ctx, r.cfg.Binary, r.runscArgs("kill", containerID, "SIGKILL")...)
			if delOut, delErr := r.runner(ctx, r.cfg.Binary, r.runscArgs("delete", "--force", containerID)...); delErr != nil {
				return fmt.Errorf("checkpoint: runsc delete %s: %w (output: %s)",
					containerID, delErr, strings.TrimSpace(string(delOut)))
			}
		}
		if createOut, createErr := r.runner(ctx, r.cfg.Binary, r.runscArgs("create", "--bundle="+bundle, containerID)...); createErr != nil {
			return fmt.Errorf("checkpoint: runsc create %s: %w (output: %s)",
				containerID, createErr, strings.TrimSpace(string(createOut)))
		}
	}

	sub := []string{
		"restore",
		"--image-path=" + memDir,
		"--background=false",
		"--detach",
	}
	if !r.cfg.ReplaceExisting && bundle != "" {
		sub = append(sub, "--bundle="+bundle)
	}
	sub = append(sub, containerID)

	out, err := r.runner(ctx, r.cfg.Binary, r.runscArgs(sub...)...)
	if err != nil {
		return fmt.Errorf("checkpoint: runsc restore %s: %w (output: %s)",
			containerID, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// Dump executes runsc checkpoint into a fresh unique directory and returns its
// path along with an idempotent cleanup function.
func (d *RunscDumper) Dump(ctx context.Context, containerID string) (string, func(), error) {
	if strings.TrimSpace(containerID) == "" {
		return "", nil, errors.New("checkpoint: empty containerID")
	}
	tmpRoot, err := os.MkdirTemp(d.cfg.WorkDir, "anyagent-runsc-*")
	if err != nil {
		return "", nil, fmt.Errorf("checkpoint: create temp dir: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(tmpRoot) }

	// gVisor requires every --image-path directory to be unique.
	imageDir := filepath.Join(tmpRoot, "image")
	args := make([]string, 0, len(d.cfg.RootArgs)+6)
	args = append(args, d.cfg.RootArgs...)
	args = append(args,
		"checkpoint",
		"--image-path="+imageDir,
		"--leave-running",
		"--exclude-committed-zero-pages",
	)
	if d.cfg.Compression != "" {
		args = append(args, "--compression="+d.cfg.Compression)
	}
	args = append(args, containerID)

	out, err := d.runner(ctx, d.cfg.Binary, args...)
	if err != nil {
		cleanup()
		return "", nil, fmt.Errorf("checkpoint: runsc checkpoint %s: %w (output: %s)",
			containerID, err, strings.TrimSpace(string(out)))
	}
	if fi, statErr := os.Stat(imageDir); statErr != nil || !fi.IsDir() {
		cleanup()
		return "", nil, fmt.Errorf("checkpoint: runsc produced no image dir at %s", imageDir)
	}
	return imageDir, cleanup, nil
}

type TarSection struct {
	Prefix string
	Dir    string
}

func ArchiveTarGZ(ctx context.Context, dir string, dst io.Writer) error {
	return ArchiveSectionsTarGZ(ctx, dst, []TarSection{{Dir: dir}})
}

func ArchiveSectionsTarGZ(ctx context.Context, dst io.Writer, sections []TarSection) error {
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

// ExtractTarGZ unpacks a gzip-compressed tar stream into dstDir, rejecting
// path traversal entries.
func ExtractTarGZ(ctx context.Context, src io.Reader, dstDir string) error {
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return fmt.Errorf("checkpoint: create extract dir: %w", err)
	}
	absDst, err := filepath.Abs(dstDir)
	if err != nil {
		return err
	}
	gz, err := gzip.NewReader(src)
	if err != nil {
		return fmt.Errorf("checkpoint: open gzip stream: %w", err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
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
		target := filepath.Join(absDst, clean)
		if target != absDst && !strings.HasPrefix(target, absDst+string(filepath.Separator)) {
			return fmt.Errorf("checkpoint: tar path escapes destination %q", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			mode := fs.FileMode(hdr.Mode) & 0o777
			if mode == 0 {
				mode = 0o755
			}
			if err := os.MkdirAll(target, mode); err != nil {
				return err
			}
		case tar.TypeSymlink:
			if err := validateSymlinkTarget(absDst, target, hdr.Linkname); err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			_ = os.Remove(target)
			if err := os.Symlink(hdr.Linkname, target); err != nil {
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			mode := fs.FileMode(hdr.Mode) & 0o777
			if mode == 0 {
				mode = 0o600
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
			if err != nil {
				return err
			}
			_, copyErr := io.Copy(f, tr)
			closeErr := f.Close()
			if copyErr != nil {
				return copyErr
			}
			if closeErr != nil {
				return closeErr
			}
		}
	}
}

func validateSymlinkTarget(absRoot, linkPath, linkTarget string) error {
	if filepath.IsAbs(linkTarget) || strings.HasPrefix(linkTarget, `\`) {
		return fmt.Errorf("checkpoint: unsafe absolute symlink target %q", linkTarget)
	}
	resolved := filepath.Clean(filepath.Join(filepath.Dir(linkPath), filepath.FromSlash(linkTarget)))
	if resolved != absRoot && !strings.HasPrefix(resolved, absRoot+string(filepath.Separator)) {
		return fmt.Errorf("checkpoint: symlink target %q escapes destination", linkTarget)
	}
	return nil
}

func SyncDir(ctx context.Context, srcDir, dstDir string) error {
	fi, err := os.Stat(srcDir)
	if err != nil || !fi.IsDir() {
		return fmt.Errorf("checkpoint: invalid sync source %q: %w", srcDir, err)
	}
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return fmt.Errorf("checkpoint: create sync destination %q: %w", dstDir, err)
	}
	absDst, err := filepath.Abs(dstDir)
	if err != nil {
		return err
	}
	existing, err := os.ReadDir(absDst)
	if err != nil {
		return err
	}
	for _, entry := range existing {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := os.RemoveAll(filepath.Join(absDst, entry.Name())); err != nil {
			return err
		}
	}
	return filepath.WalkDir(srcDir, func(path string, d fs.DirEntry, err error) error {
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
		target := filepath.Join(absDst, rel)
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			link, err := os.Readlink(path)
			if err != nil {
				return err
			}
			if err := validateSymlinkTarget(absDst, target, link); err != nil {
				return err
			}
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				return err
			}
			return os.Symlink(link, target)
		}
		if d.IsDir() {
			mode := info.Mode().Perm()
			if mode == 0 {
				mode = 0o755
			}
			return os.MkdirAll(target, mode)
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		src, err := os.Open(path)
		if err != nil {
			return err
		}
		dst, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm())
		if err != nil {
			_ = src.Close()
			return err
		}
		_, copyErr := io.Copy(dst, src)
		closeDstErr := dst.Close()
		closeSrcErr := src.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeDstErr != nil {
			return closeDstErr
		}
		return closeSrcErr
	})
}

func DiscoverOverlayUpperDir(mountPoint string) string {
	if strings.TrimSpace(mountPoint) == "" {
		return ""
	}
	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return ""
	}
	defer f.Close()
	return ParseOverlayUpperDir(f, mountPoint)
}

func ParseOverlayUpperDir(r io.Reader, mountPoint string) string {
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
