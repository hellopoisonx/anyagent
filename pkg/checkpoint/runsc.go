package checkpoint

import (
	"context"
	"errors"
	"fmt"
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
	if err != nil {
		return fmt.Errorf("checkpoint: stat imageDir %q: %w", imageDir, err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("checkpoint: imageDir %q is not a directory", imageDir)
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
	fi, statErr := os.Stat(imageDir)
	if statErr != nil {
		cleanup()
		return "", nil, fmt.Errorf("checkpoint: stat runsc image dir %s: %w", imageDir, statErr)
	}
	if !fi.IsDir() {
		cleanup()
		return "", nil, fmt.Errorf("checkpoint: runsc image path %s is not a directory", imageDir)
	}
	return imageDir, cleanup, nil
}
