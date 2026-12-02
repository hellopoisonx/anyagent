package checkpoint

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
)

const (
	DefaultKubeletPodsDir      = "/var/lib/kubelet/pods"
	DefaultBundleRoot          = "/run/containerd/io.containerd.runtime.v2.task/k8s.io"
	DefaultRestoreStageRoot    = "/var/lib/anyagent/restore"
	DefaultWorkspaceVolumeName = "workspace"
)

type LocalBackendConfig struct {
	Dumper              Dumper
	Restorer            Restorer
	Store               Store
	KubeletPodsDir      string
	BundleRoot          string
	StageRoot           string
	WorkspaceVolumeName string
}

// LocalBackend executes checkpoint, restore, and pre-start staging directly on
// the local host using runsc and a checkpoint Store. It is shared by both the
// node-agent HTTP daemon and local-mode checkpoint.Service.
type LocalBackend struct {
	dumper     Dumper
	restorer   Restorer
	store      Store
	podsDir    string
	bundleRoot string
	stageRoot  string
	volName    string
}

var _ Backend = (*LocalBackend)(nil)

func NewLocalBackend(cfg LocalBackendConfig) (*LocalBackend, error) {
	if cfg.Dumper == nil {
		return nil, errors.New("checkpoint: LocalBackendConfig.Dumper is required")
	}
	if cfg.Store == nil {
		return nil, errors.New("checkpoint: LocalBackendConfig.Store is required")
	}
	podsDir := cfg.KubeletPodsDir
	if podsDir == "" {
		podsDir = DefaultKubeletPodsDir
	}
	bundleRoot := cfg.BundleRoot
	if bundleRoot == "" {
		bundleRoot = DefaultBundleRoot
	}
	stageRoot := cfg.StageRoot
	if stageRoot == "" {
		stageRoot = DefaultRestoreStageRoot
	}
	volName := cfg.WorkspaceVolumeName
	if volName == "" {
		volName = DefaultWorkspaceVolumeName
	}
	return &LocalBackend{
		dumper:     cfg.Dumper,
		restorer:   cfg.Restorer,
		store:      cfg.Store,
		podsDir:    podsDir,
		bundleRoot: bundleRoot,
		stageRoot:  stageRoot,
		volName:    volName,
	}, nil
}

func (b *LocalBackend) resolveWorkspaceDir(t Target) string {
	if t.WorkspacePath != "" {
		return t.WorkspacePath
	}
	if t.PodUID == "" {
		return ""
	}
	vol := t.WorkspaceVolumeName
	if vol == "" {
		vol = b.volName
	}
	return filepath.Join(b.podsDir, t.PodUID, "volumes", "kubernetes.io~empty-dir", vol)
}

func (b *LocalBackend) resolveRootfsDir(t Target) string {
	if t.RootfsPath != "" {
		return t.RootfsPath
	}
	if b.bundleRoot == "" || t.ContainerID == "" {
		return ""
	}
	return discoverOverlayUpperDir(filepath.Join(b.bundleRoot, t.ContainerID, "rootfs"))
}

func (b *LocalBackend) Checkpoint(ctx context.Context, target Target, meta UploadMeta) (Stored, error) {
	if strings.TrimSpace(target.TenantID) == "" || strings.TrimSpace(target.ContainerID) == "" {
		return Stored{}, errors.New("checkpoint: tenantID and containerID are required")
	}
	if err := ValidateTargetSegments(target); err != nil {
		return Stored{}, err
	}
	if meta.TenantID == "" {
		meta.TenantID = target.TenantID
	}
	if meta.AgentID == "" {
		meta.AgentID = target.AgentID
	}
	if meta.ContainerID == "" {
		meta.ContainerID = target.ContainerID
	}

	memDir, cleanup, err := b.dumper.Dump(ctx, target.ContainerID)
	if err != nil {
		return Stored{}, err
	}
	defer cleanup()

	sections := []TarSection{{Prefix: "memory", Dir: memDir}}
	if wsDir := existingDir(b.resolveWorkspaceDir(target)); wsDir != "" {
		sections = append(sections, TarSection{Prefix: "workspace", Dir: wsDir})
		meta.HasWorkspace = true
	}
	if rootfsDir := existingDir(b.resolveRootfsDir(target)); rootfsDir != "" {
		sections = append(sections, TarSection{Prefix: "rootfs", Dir: rootfsDir})
		meta.HasRootfs = true
	}
	return b.store.UploadSections(ctx, meta, sections)
}

func (b *LocalBackend) Restore(ctx context.Context, target Target) (Restored, bool, error) {
	if b.restorer == nil {
		return Restored{}, false, errors.New("checkpoint: restore requires LocalBackendConfig.Restorer")
	}
	if strings.TrimSpace(target.TenantID) == "" || strings.TrimSpace(target.ContainerID) == "" {
		return Restored{}, false, errors.New("checkpoint: tenantID and containerID are required")
	}
	if err := ValidateTargetSegments(target); err != nil {
		return Restored{}, false, err
	}

	manifest, imageDir, cleanup, err := b.store.DownloadLatest(ctx, target.TenantID, target.AgentID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return Restored{}, false, nil
		}
		return Restored{}, false, err
	}
	defer cleanup()

	var restoredWorkspace, restoredRootfs bool
	if wsSrc := existingDir(filepath.Join(imageDir, "workspace")); wsSrc != "" {
		if wsDst := b.resolveWorkspaceDir(target); wsDst != "" {
			if err := syncDir(ctx, wsSrc, wsDst); err != nil {
				return Restored{}, false, fmt.Errorf("restore workspace: %w", err)
			}
			restoredWorkspace = true
		}
	}
	if rfsSrc := existingDir(filepath.Join(imageDir, "rootfs")); rfsSrc != "" {
		if rfsDst := b.resolveRootfsDir(target); rfsDst != "" {
			if err := syncDir(ctx, rfsSrc, rfsDst); err != nil {
				return Restored{}, false, fmt.Errorf("restore rootfs: %w", err)
			}
			restoredRootfs = true
		}
	}
	if err := b.restorer.Restore(ctx, target.ContainerID, imageDir); err != nil {
		return Restored{}, false, err
	}
	restored := manifest.ToRestored(target.ContainerID)
	restored.HasWorkspace = restoredWorkspace
	restored.HasRootfs = restoredRootfs
	return restored, true, nil
}

func (b *LocalBackend) Stage(ctx context.Context, target Target, generation uint64) (StagedRestore, bool, error) {
	if strings.TrimSpace(target.TenantID) == "" {
		return StagedRestore{}, false, errors.New("checkpoint: tenantID is required")
	}
	if err := ValidateTargetSegments(target); err != nil {
		return StagedRestore{}, false, err
	}

	manifest, imageDir, cleanup, err := b.store.DownloadLatest(ctx, target.TenantID, target.AgentID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return StagedRestore{}, false, nil
		}
		return StagedRestore{}, false, err
	}
	defer cleanup()

	stageDir := filepath.Join(b.stageRoot, safeStageKey(target.TenantID), fmt.Sprintf("gen-%d", generation))
	memDst := filepath.Join(stageDir, "memory")
	if err := syncDir(ctx, resolveMemoryImageDir(imageDir), memDst); err != nil {
		return StagedRestore{}, false, fmt.Errorf("stage memory: %w", err)
	}

	staged := manifest.ToStaged(memDst)
	staged.HasWorkspace = false
	staged.HasRootfs = false
	if wsSrc := existingDir(filepath.Join(imageDir, "workspace")); wsSrc != "" {
		wsDst := filepath.Join(stageDir, "workspace")
		if err := syncDir(ctx, wsSrc, wsDst); err != nil {
			return StagedRestore{}, false, fmt.Errorf("stage workspace: %w", err)
		}
		staged.WorkspaceDir = wsDst
		staged.HasWorkspace = true
	}
	if rfsSrc := existingDir(filepath.Join(imageDir, "rootfs")); rfsSrc != "" {
		rfsDst := filepath.Join(stageDir, "rootfs")
		if err := syncDir(ctx, rfsSrc, rfsDst); err != nil {
			return StagedRestore{}, false, fmt.Errorf("stage rootfs: %w", err)
		}
		staged.RootfsDir = rfsDst
		staged.HasRootfs = true
	}
	return staged, true, nil
}

func safeStageKey(tenantID string) string {
	sum := sha256.Sum256([]byte(tenantID))
	return hex.EncodeToString(sum[:8])
}

// ValidateTargetSegments verifies that path-segment fields on t contain no
// directory separators, NUL bytes, or traversal sequences.
func ValidateTargetSegments(t Target) error {
	for _, pair := range [][2]string{
		{"tenantID", t.TenantID},
		{"agentID", t.AgentID},
		{"containerID", t.ContainerID},
		{"podUID", t.PodUID},
		{"workspaceVolumeName", t.WorkspaceVolumeName},
	} {
		if err := validatePathSegment(pair[0], pair[1]); err != nil {
			return err
		}
	}
	return nil
}

func validatePathSegment(field, val string) error {
	if val == "" {
		return nil
	}
	if strings.ContainsAny(val, `/\`+"\x00") || val == "." || val == ".." || strings.Contains(val, "..") || filepath.Base(val) != val {
		return fmt.Errorf("checkpoint: invalid %s %q", field, val)
	}
	return nil
}
