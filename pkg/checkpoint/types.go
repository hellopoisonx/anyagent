package checkpoint

import (
	"context"
	"errors"
	"time"

	"anyagent/pkg/ctxmgr/event"
)

var ErrNotFound = errors.New("checkpoint: no stored checkpoint image found")

type Target struct {
	TenantID            string `json:"tenantID,omitempty"`
	AgentID             string `json:"agentID,omitempty"`
	ContainerID         string `json:"containerID,omitempty"`
	NodeName            string `json:"nodeName,omitempty"`
	NodeAddr            string `json:"nodeAddr,omitempty"`
	PodName             string `json:"podName,omitempty"`
	PodUID              string `json:"podUID,omitempty"`
	WorkspacePath       string `json:"workspacePath,omitempty"`
	WorkspaceVolumeName string `json:"workspaceVolumeName,omitempty"`
	RootfsPath          string `json:"rootfsPath,omitempty"`
}

type UploadMeta struct {
	TenantID     string       `json:"tenantID"`
	AgentID      string       `json:"agentID"`
	ContainerID  string       `json:"containerID"`
	CheckpointID uint64       `json:"checkpointID"`
	OpType       event.OpType `json:"opType"`
	Head         bool         `json:"head"`
	HasWorkspace bool         `json:"hasWorkspace,omitempty"`
	HasRootfs    bool         `json:"hasRootfs,omitempty"`
}

type ImageMeta struct {
	CheckpointID uint64       `json:"checkpointID"`
	OpType       event.OpType `json:"opType"`
	Head         bool         `json:"head"`
	HasWorkspace bool         `json:"hasWorkspace,omitempty"`
	HasRootfs    bool         `json:"hasRootfs,omitempty"`
	ImageKey     string       `json:"imageKey"`
	ImageURL     string       `json:"imageURL"`
	SizeBytes    int64        `json:"sizeBytes"`
}

type Stored struct {
	ImageMeta
	ContainerID string    `json:"containerID"`
	CreatedAt   time.Time `json:"createdAt"`
}

type Restored struct {
	ImageMeta
	AgentID     string    `json:"agentID,omitempty"`
	ContainerID string    `json:"containerID"`
	RestoredAt  time.Time `json:"restoredAt"`
}

type StagedRestore struct {
	ImageMeta
	AgentID      string    `json:"agentID,omitempty"`
	MemoryDir    string    `json:"memoryDir"`
	WorkspaceDir string    `json:"workspaceDir,omitempty"`
	RootfsDir    string    `json:"rootfsDir,omitempty"`
	StagedAt     time.Time `json:"stagedAt"`
}

func (s StagedRestore) ToRestored(containerID string) Restored {
	return Restored{
		ImageMeta:   s.ImageMeta,
		AgentID:     s.AgentID,
		ContainerID: containerID,
		RestoredAt:  time.Now().UTC(),
	}
}

type LatestManifest struct {
	ImageMeta
	TenantID    string    `json:"tenantID"`
	AgentID     string    `json:"agentID"`
	ContainerID string    `json:"containerID"`
	CreatedAt   time.Time `json:"createdAt"`
}

func (m LatestManifest) ToRestored(containerID string) Restored {
	return Restored{
		ImageMeta:   m.ImageMeta,
		AgentID:     m.AgentID,
		ContainerID: containerID,
		RestoredAt:  time.Now().UTC(),
	}
}

func (m LatestManifest) ToStaged(memoryDir string) StagedRestore {
	return StagedRestore{
		ImageMeta: m.ImageMeta,
		AgentID:   m.AgentID,
		MemoryDir: memoryDir,
		StagedAt:  time.Now().UTC(),
	}
}

type TarSection struct {
	Prefix string
	Dir    string
}

type Dumper interface {
	Dump(ctx context.Context, containerID string) (imageDir string, cleanup func(), err error)
}

type Restorer interface {
	Restore(ctx context.Context, containerID, imageDir string) error
}

type Store interface {
	UploadSections(ctx context.Context, meta UploadMeta, sections []TarSection) (Stored, error)
	DownloadLatest(ctx context.Context, tenantID, agentID string) (manifest LatestManifest, imageDir string, cleanup func(), err error)
}

// Backend executes checkpoint, restore, and pre-start stage operations either
// locally on the host (LocalBackend) or remotely via HTTP (nodeagent.Client).
type Backend interface {
	Checkpoint(ctx context.Context, target Target, meta UploadMeta) (Stored, error)
	Restore(ctx context.Context, target Target) (Restored, bool, error)
	Stage(ctx context.Context, target Target, generation uint64) (StagedRestore, bool, error)
}
