// Package checkpoint subscribes to context-checkpoint events on tenant buses,
// triggers asynchronous single-flight gVisor `runsc checkpoint` snapshots
// (--exclude-committed-zero-pages --leave-running), and streams the resulting
// checkpoint images to SeaweedFS.
package checkpoint

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr"
	"anyagent/pkg/logs"
)

// ErrNotFound indicates no persisted checkpoint image exists in storage for
// the requested tenant or agent.
var ErrNotFound = errors.New("checkpoint: no stored checkpoint image found")

// Bus domain events emitted after background checkpoint persistence or restore settles.
const (
	EventStored        bus.Type = "checkpoint.stored"
	EventFailed        bus.Type = "checkpoint.failed"
	EventRestored      bus.Type = "checkpoint.restored"
	EventRestoreFailed bus.Type = "checkpoint.restore_failed"
)

// Stored is the payload of EventStored.
type Stored struct {
	CheckpointID uint64    `json:"checkpointID"`
	OpType       string    `json:"opType"`
	Head         bool      `json:"head"`
	HasWorkspace bool      `json:"hasWorkspace,omitempty"`
	HasRootfs    bool      `json:"hasRootfs,omitempty"`
	ContainerID  string    `json:"containerID"`
	ImageKey     string    `json:"imageKey"`
	ImageURL     string    `json:"imageURL"`
	SizeBytes    int64     `json:"sizeBytes"`
	CreatedAt    time.Time `json:"createdAt"`
}

// Failed is the payload of EventFailed.
type Failed struct {
	CheckpointID uint64 `json:"checkpointID"`
	OpType       string `json:"opType"`
	ContainerID  string `json:"containerID,omitempty"`
	Error        string `json:"error"`
}

// Restored is the payload of EventRestored.
type Restored struct {
	CheckpointID uint64    `json:"checkpointID"`
	AgentID      string    `json:"agentID,omitempty"`
	OpType       string    `json:"opType"`
	Head         bool      `json:"head"`
	HasWorkspace bool      `json:"hasWorkspace,omitempty"`
	HasRootfs    bool      `json:"hasRootfs,omitempty"`
	ContainerID  string    `json:"containerID"`
	ImageKey     string    `json:"imageKey"`
	ImageURL     string    `json:"imageURL"`
	SizeBytes    int64     `json:"sizeBytes"`
	RestoredAt   time.Time `json:"restoredAt"`
}

// RestoreFailed is the payload of EventRestoreFailed.
type RestoreFailed struct {
	CheckpointID uint64 `json:"checkpointID,omitempty"`
	ContainerID  string `json:"containerID,omitempty"`
	Error        string `json:"error"`
}

// Dumper creates a local checkpoint image directory for containerID.
type Dumper interface {
	Dump(ctx context.Context, containerID string) (imageDir string, cleanup func(), err error)
}

// Uploader persists a checkpoint image directory to shared distributed storage.
type Uploader interface {
	UploadDir(ctx context.Context, meta UploadMeta, imageDir string) (Stored, error)
}

type SectionUploader interface {
	UploadSections(ctx context.Context, meta UploadMeta, sections []TarSection) (Stored, error)
}

type Downloader interface {
	DownloadLatest(ctx context.Context, tenantID, agentID string) (manifest LatestManifest, imageDir string, cleanup func(), err error)
}

type Restorer interface {
	Restore(ctx context.Context, containerID, imageDir string) error
}

type ContainerResolver func(ctx context.Context, tenantID, agentID string) (string, error)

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

type TargetResolver func(ctx context.Context, tenantID, agentID string) (Target, error)

type StagedRestore struct {
	CheckpointID uint64    `json:"checkpointID"`
	AgentID      string    `json:"agentID,omitempty"`
	OpType       string    `json:"opType,omitempty"`
	Head         bool      `json:"head,omitempty"`
	HasWorkspace bool      `json:"hasWorkspace,omitempty"`
	HasRootfs    bool      `json:"hasRootfs,omitempty"`
	MemoryDir    string    `json:"memoryDir"`
	WorkspaceDir string    `json:"workspaceDir,omitempty"`
	RootfsDir    string    `json:"rootfsDir,omitempty"`
	ImageKey     string    `json:"imageKey"`
	ImageURL     string    `json:"imageURL"`
	SizeBytes    int64     `json:"sizeBytes"`
	StagedAt     time.Time `json:"stagedAt"`
}

type NodeExecutor interface {
	CheckpointNode(ctx context.Context, target Target, meta UploadMeta) (Stored, error)
	RestoreNode(ctx context.Context, target Target) (Restored, bool, error)
	StageNode(ctx context.Context, target Target, generation uint64) (StagedRestore, bool, error)
}

type Options struct {
	Dumper         Dumper
	Uploader       Uploader
	Downloader     Downloader
	Restorer       Restorer
	Resolver       ContainerResolver
	TargetResolver TargetResolver
	NodeExecutor   NodeExecutor
	Timeout        time.Duration
}
type pendingJob struct {
	agentID string
	ev      ctxmgr.ContextCheckpointed
}

type tenantLane struct {
	mu            sync.Mutex
	running       bool
	latestPending *pendingJob
}

// Service coordinates non-blocking, single-flight-coalesced gVisor checkpoints
// per tenant sandbox and uploads them to SeaweedFS.
type Service struct {
	dumper         Dumper
	uploader       Uploader
	downloader     Downloader
	restorer       Restorer
	resolver       ContainerResolver
	targetResolver TargetResolver
	nodeExec       NodeExecutor
	timeout        time.Duration

	ctx    context.Context
	cancel context.CancelFunc

	mu    sync.Mutex
	lanes map[string]*tenantLane
	buses map[string]*bus.Bus
	wg    sync.WaitGroup
}

func NewService(opts Options) (*Service, error) {
	if opts.NodeExecutor == nil {
		if opts.Dumper == nil {
			return nil, errors.New("checkpoint: Options.Dumper is required")
		}
		if opts.Uploader == nil {
			return nil, errors.New("checkpoint: Options.Uploader is required")
		}
	}
	if opts.TargetResolver == nil && opts.Resolver == nil {
		return nil, errors.New("checkpoint: Options.Resolver or Options.TargetResolver is required")
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{
		dumper:         opts.Dumper,
		uploader:       opts.Uploader,
		downloader:     opts.Downloader,
		restorer:       opts.Restorer,
		resolver:       opts.Resolver,
		targetResolver: opts.TargetResolver,
		nodeExec:       opts.NodeExecutor,
		timeout:        timeout,
		ctx:            ctx,
		cancel:         cancel,
		lanes:          make(map[string]*tenantLane),
		buses:          make(map[string]*bus.Bus),
	}, nil
}

// AttachManager wires Service onto every tenant Bus created by mgr.
func (s *Service) AttachManager(mgr *bus.Manager) {
	mgr.OnTenant(func(tenantID string, b *bus.Bus) {
		s.AttachTenant(tenantID, b)
	})
	mgr.OnCloseTenant(func(tenantID string) {
		s.mu.Lock()
		delete(s.lanes, tenantID)
		delete(s.buses, tenantID)
		s.mu.Unlock()
	})
}

// AttachTenant subscribes to EventContextCheckpointed on b for tenantID.
func (s *Service) AttachTenant(tenantID string, b *bus.Bus) func() {
	s.mu.Lock()
	s.buses[tenantID] = b
	s.mu.Unlock()
	unsub := bus.Subscribe[ctxmgr.ContextCheckpointed](b, string(ctxmgr.EventContextCheckpointed),
		func(_ context.Context, e bus.Event[ctxmgr.ContextCheckpointed]) error {
			s.schedule(tenantID, b, pendingJob{agentID: e.AgentID, ev: e.Payload})
			return nil
		})
	return func() {
		unsub()
		s.mu.Lock()
		if s.buses[tenantID] == b {
			delete(s.buses, tenantID)
		}
		s.mu.Unlock()
	}
}

func (s *Service) schedule(tenantID string, b *bus.Bus, job pendingJob) {
	if s.ctx.Err() != nil {
		return
	}
	s.mu.Lock()
	lane, ok := s.lanes[tenantID]
	if !ok {
		lane = &tenantLane{}
		s.lanes[tenantID] = lane
	}
	s.mu.Unlock()

	lane.mu.Lock()
	if lane.running {
		cp := job
		lane.latestPending = &cp
		lane.mu.Unlock()
		return
	}
	lane.running = true
	s.wg.Add(1)
	lane.mu.Unlock()

	go s.runLane(tenantID, b, lane, job)
}

func (s *Service) runLane(tenantID string, b *bus.Bus, lane *tenantLane, current pendingJob) {
	defer s.wg.Done()
	for {
		if s.ctx.Err() == nil {
			s.executeOne(tenantID, b, current)
		}
		lane.mu.Lock()
		if lane.latestPending == nil || s.ctx.Err() != nil {
			lane.latestPending = nil
			lane.running = false
			lane.mu.Unlock()
			return
		}
		current = *lane.latestPending
		lane.latestPending = nil
		lane.mu.Unlock()
	}
}

func (s *Service) resolveTarget(ctx context.Context, tenantID, agentID string) (Target, error) {
	if s.targetResolver != nil {
		t, err := s.targetResolver(ctx, tenantID, agentID)
		if err != nil {
			return Target{}, err
		}
		if t.TenantID == "" {
			t.TenantID = tenantID
		}
		if t.AgentID == "" {
			t.AgentID = agentID
		}
		return t, nil
	}
	cid, err := s.resolver(ctx, tenantID, agentID)
	if err != nil {
		return Target{}, err
	}
	return Target{TenantID: tenantID, AgentID: agentID, ContainerID: cid}, nil
}

func (s *Service) executeOne(tenantID string, b *bus.Bus, job pendingJob) {
	ctx, cancel := context.WithTimeout(s.ctx, s.timeout)
	defer cancel()

	target, err := s.resolveTarget(ctx, tenantID, job.agentID)
	if err != nil {
		s.publishFailure(b, job, "", err)
		return
	}

	meta := UploadMeta{
		TenantID:     tenantID,
		AgentID:      job.agentID,
		ContainerID:  target.ContainerID,
		CheckpointID: job.ev.CheckpointID,
		OpType:       string(job.ev.OpType),
		Head:         job.ev.Head,
	}

	var stored Stored
	if s.nodeExec != nil {
		stored, err = s.nodeExec.CheckpointNode(ctx, target, meta)
	} else {
		stored, err = s.dumpAndUploadLocal(ctx, target, meta)
	}
	if err != nil {
		s.publishFailure(b, job, target.ContainerID, err)
		return
	}
	if _, pubErr := bus.Publish(b, context.Background(), EventStored, job.agentID, stored); pubErr != nil && !errors.Is(pubErr, bus.ErrClosed) {
		logs.Error("checkpoint: publish stored event failed",
			zap.String("tenant", tenantID), zap.String("agent", job.agentID), zap.Error(pubErr))
	}
}

func (s *Service) dumpAndUploadLocal(ctx context.Context, target Target, meta UploadMeta) (Stored, error) {
	imageDir, cleanup, err := s.dumper.Dump(ctx, target.ContainerID)
	if err != nil {
		return Stored{}, err
	}
	defer cleanup()

	wsDir := existingDir(target.WorkspacePath)
	rootfsDir := existingDir(target.RootfsPath)
	if wsDir != "" || rootfsDir != "" {
		if su, ok := s.uploader.(SectionUploader); ok {
			sections := []TarSection{{Prefix: "memory", Dir: imageDir}}
			if wsDir != "" {
				sections = append(sections, TarSection{Prefix: "workspace", Dir: wsDir})
				meta.HasWorkspace = true
			}
			if rootfsDir != "" {
				sections = append(sections, TarSection{Prefix: "rootfs", Dir: rootfsDir})
				meta.HasRootfs = true
			}
			return su.UploadSections(ctx, meta, sections)
		}
	}
	return s.uploader.UploadDir(ctx, meta, imageDir)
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

func (s *Service) publishFailure(b *bus.Bus, job pendingJob, containerID string, err error) {
	logs.Error("checkpoint: async snapshot failed",
		zap.String("agent", job.agentID),
		zap.String("container", containerID),
		zap.Uint64("checkpoint", job.ev.CheckpointID),
		zap.Error(err))
	_, _ = bus.Publish(b, context.Background(), EventFailed, job.agentID, Failed{
		CheckpointID: job.ev.CheckpointID,
		OpType:       string(job.ev.OpType),
		ContainerID:  containerID,
		Error:        err.Error(),
	})
}

func (s *Service) RestoreLatest(ctx context.Context, tenantID, agentID, containerID string) (Restored, bool, error) {
	return s.RestoreTarget(ctx, Target{
		TenantID:    tenantID,
		AgentID:     agentID,
		ContainerID: containerID,
	})
}

func (s *Service) RestoreTarget(ctx context.Context, target Target) (Restored, bool, error) {
	if s.nodeExec == nil && (s.downloader == nil || s.restorer == nil) {
		return Restored{}, false, errors.New("checkpoint: restore requires NodeExecutor or Downloader and Restorer")
	}
	if ctx == nil {
		ctx = s.ctx
	}
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		ctx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}
	if target.ContainerID == "" && (s.targetResolver != nil || s.resolver != nil) {
		resolved, err := s.resolveTarget(ctx, target.TenantID, target.AgentID)
		if err != nil {
			s.publishRestoreFailure(target.TenantID, target.AgentID, 0, "", err)
			return Restored{}, false, err
		}
		if target.ContainerID == "" {
			target.ContainerID = resolved.ContainerID
		}
		if target.NodeName == "" {
			target.NodeName = resolved.NodeName
		}
		if target.NodeAddr == "" {
			target.NodeAddr = resolved.NodeAddr
		}
		if target.PodName == "" {
			target.PodName = resolved.PodName
		}
		if target.PodUID == "" {
			target.PodUID = resolved.PodUID
		}
		if target.WorkspacePath == "" {
			target.WorkspacePath = resolved.WorkspacePath
		}
		if target.RootfsPath == "" {
			target.RootfsPath = resolved.RootfsPath
		}
	}

	var (
		restored Restored
		found    bool
		evAgent  = target.AgentID
		err      error
	)
	if s.nodeExec != nil {
		restored, found, err = s.nodeExec.RestoreNode(ctx, target)
		if err != nil {
			s.publishRestoreFailure(target.TenantID, target.AgentID, restored.CheckpointID, target.ContainerID, err)
			return Restored{}, false, err
		}
		if !found {
			return Restored{}, false, nil
		}
		if evAgent == "" {
			evAgent = restored.AgentID
		}
	} else {
		manifest, imageDir, cleanup, dlErr := s.downloader.DownloadLatest(ctx, target.TenantID, target.AgentID)
		if dlErr != nil {
			if errors.Is(dlErr, ErrNotFound) {
				return Restored{}, false, nil
			}
			s.publishRestoreFailure(target.TenantID, target.AgentID, 0, target.ContainerID, dlErr)
			return Restored{}, false, dlErr
		}
		defer cleanup()

		if wsSrc := existingDir(filepath.Join(imageDir, "workspace")); wsSrc != "" && target.WorkspacePath != "" {
			if syncErr := SyncDir(ctx, wsSrc, target.WorkspacePath); syncErr != nil {
				s.publishRestoreFailure(target.TenantID, manifest.AgentID, manifest.CheckpointID, target.ContainerID, syncErr)
				return Restored{}, false, syncErr
			}
		}
		if rfsSrc := existingDir(filepath.Join(imageDir, "rootfs")); rfsSrc != "" && target.RootfsPath != "" {
			if syncErr := SyncDir(ctx, rfsSrc, target.RootfsPath); syncErr != nil {
				s.publishRestoreFailure(target.TenantID, manifest.AgentID, manifest.CheckpointID, target.ContainerID, syncErr)
				return Restored{}, false, syncErr
			}
		}
		if rErr := s.restorer.Restore(ctx, target.ContainerID, imageDir); rErr != nil {
			s.publishRestoreFailure(target.TenantID, manifest.AgentID, manifest.CheckpointID, target.ContainerID, rErr)
			return Restored{}, false, rErr
		}
		if evAgent == "" {
			evAgent = manifest.AgentID
		}
		restored = Restored{
			CheckpointID: manifest.CheckpointID,
			AgentID:      manifest.AgentID,
			OpType:       manifest.OpType,
			Head:         manifest.Head,
			HasWorkspace: manifest.HasWorkspace,
			HasRootfs:    manifest.HasRootfs,
			ContainerID:  target.ContainerID,
			ImageKey:     manifest.ImageKey,
			ImageURL:     manifest.ImageURL,
			SizeBytes:    manifest.SizeBytes,
			RestoredAt:   time.Now().UTC(),
		}
	}

	if b := s.tenantBus(target.TenantID); b != nil {
		if _, pubErr := bus.Publish(b, context.Background(), EventRestored, evAgent, restored); pubErr != nil && !errors.Is(pubErr, bus.ErrClosed) {
			logs.Error("checkpoint: publish restored event failed",
				zap.String("tenant", target.TenantID), zap.String("agent", evAgent), zap.Error(pubErr))
		}
	}
	return restored, true, nil
}

func (s *Service) StageTarget(ctx context.Context, target Target, generation uint64) (StagedRestore, bool, error) {
	if s.nodeExec == nil {
		return StagedRestore{}, false, errors.New("checkpoint: StageTarget requires NodeExecutor")
	}
	if ctx == nil {
		ctx = s.ctx
	}
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		ctx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}
	staged, found, err := s.nodeExec.StageNode(ctx, target, generation)
	if err != nil {
		s.publishRestoreFailure(target.TenantID, target.AgentID, staged.CheckpointID, target.ContainerID, err)
		return StagedRestore{}, false, err
	}
	return staged, found, nil
}

func (s *Service) PublishRestored(tenantID, agentID string, restored Restored) {
	if b := s.tenantBus(tenantID); b != nil {
		if _, pubErr := bus.Publish(b, context.Background(), EventRestored, agentID, restored); pubErr != nil && !errors.Is(pubErr, bus.ErrClosed) {
			logs.Error("checkpoint: publish restored event failed",
				zap.String("tenant", tenantID), zap.String("agent", agentID), zap.Error(pubErr))
		}
	}
}

func (s *Service) tenantBus(tenantID string) *bus.Bus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buses[tenantID]
}

func (s *Service) publishRestoreFailure(tenantID, agentID string, checkpointID uint64, containerID string, err error) {
	logs.Error("checkpoint: restore failed",
		zap.String("tenant", tenantID),
		zap.String("agent", agentID),
		zap.String("container", containerID),
		zap.Uint64("checkpoint", checkpointID),
		zap.Error(err))
	if b := s.tenantBus(tenantID); b != nil {
		_, _ = bus.Publish(b, context.Background(), EventRestoreFailed, agentID, RestoreFailed{
			CheckpointID: checkpointID,
			ContainerID:  containerID,
			Error:        err.Error(),
		})
	}
}

// Close cancels in-flight checkpoints and waits for background workers to exit.
func (s *Service) Close() error {
	s.cancel()
	s.wg.Wait()
	return nil
}
