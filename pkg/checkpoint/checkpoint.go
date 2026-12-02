package checkpoint

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr/event"
	"anyagent/pkg/logs"
	"anyagent/pkg/telemetry"
)

const (
	EventStored        bus.Type = "checkpoint.stored"
	EventFailed        bus.Type = "checkpoint.failed"
	EventRestored      bus.Type = "checkpoint.restored"
	EventRestoreFailed bus.Type = "checkpoint.restore_failed"
)

type Failed struct {
	CheckpointID uint64       `json:"checkpointID"`
	OpType       event.OpType `json:"opType"`
	ContainerID  string       `json:"containerID,omitempty"`
	Error        string       `json:"error"`
}

type RestoreFailed struct {
	CheckpointID uint64 `json:"checkpointID,omitempty"`
	ContainerID  string `json:"containerID,omitempty"`
	Error        string `json:"error"`
}

type TargetResolver func(ctx context.Context, tenantID, agentID string) (Target, error)

type Options struct {
	Backend        Backend
	TargetResolver TargetResolver
	Timeout        time.Duration
}

type pendingJob struct {
	bus      *bus.Bus
	agentID  string
	ev       event.ContextCheckpointed
	traceCtx map[string]string
}

type tenantLane struct {
	mu            sync.Mutex
	running       bool
	latestPending *pendingJob
}

type Service struct {
	backend        Backend
	targetResolver TargetResolver
	timeout        time.Duration

	ctx    context.Context
	cancel context.CancelFunc

	// Lock ordering: always acquire mu before lane.mu.
	mu          sync.Mutex
	closed      bool
	lanes       map[string]*tenantLane
	buses       map[string]*bus.Bus
	unsubs      map[string]func()
	closeUnsubs map[string]func()
	wg          sync.WaitGroup
}

func NewService(opts Options) (*Service, error) {
	if opts.Backend == nil {
		return nil, errors.New("checkpoint: Options.Backend is required")
	}
	if opts.TargetResolver == nil {
		return nil, errors.New("checkpoint: Options.TargetResolver is required")
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{
		backend:        opts.Backend,
		targetResolver: opts.TargetResolver,
		timeout:        timeout,
		ctx:            ctx,
		cancel:         cancel,
		lanes:          make(map[string]*tenantLane),
		buses:          make(map[string]*bus.Bus),
		unsubs:         make(map[string]func()),
		closeUnsubs:    make(map[string]func()),
	}, nil
}

func (s *Service) AttachManager(mgr *bus.Manager) {
	mgr.OnTenant(func(tenantID string, b *bus.Bus) {
		s.AttachTenant(tenantID, b)
	})
	mgr.OnCloseTenant(s.CloseTenant)
}

func (s *Service) AttachTenant(tenantID string, b *bus.Bus) func() {
	if b == nil || tenantID == "" {
		panic("checkpoint: AttachTenant: non-empty tenantID and non-nil bus required")
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return func() {}
	}
	if s.buses[tenantID] == b {
		s.mu.Unlock()
		return func() { s.detachTenant(tenantID, b) }
	}
	prevUnsub := s.unsubs[tenantID]
	prevCloseUnsub := s.closeUnsubs[tenantID]
	unsub, err := bus.Subscribe[event.ContextCheckpointed](s.ctx, b, event.EventContextCheckpointed,
		func(ctx context.Context, e bus.Event[event.ContextCheckpointed]) error {
			s.schedule(tenantID, b, pendingJob{
				agentID:  e.AgentID,
				ev:       e.Payload,
				traceCtx: telemetry.InjectMap(ctx),
			})
			return nil
		})
	if err != nil {
		s.mu.Unlock()
		if !errors.Is(err, bus.ErrClosed) && !errors.Is(err, context.Canceled) {
			logs.Error("checkpoint: subscribe tenant bus failed",
				zap.String("tenant", tenantID), zap.Error(err))
		}
		return func() {}
	}
	s.buses[tenantID] = b
	s.unsubs[tenantID] = unsub
	delete(s.closeUnsubs, tenantID)
	s.mu.Unlock()

	if prevUnsub != nil {
		prevUnsub()
	}
	if prevCloseUnsub != nil {
		prevCloseUnsub()
	}
	unregClose := b.OnClose(func() { s.detachTenant(tenantID, b) })
	s.mu.Lock()
	if s.buses[tenantID] == b && !s.closed {
		s.closeUnsubs[tenantID] = unregClose
		s.mu.Unlock()
	} else {
		s.mu.Unlock()
		unregClose()
	}
	return func() { s.detachTenant(tenantID, b) }
}

func (s *Service) CloseTenant(tenantID string) {
	s.detachTenant(tenantID, nil)
}

func (s *Service) detachTenant(tenantID string, b *bus.Bus) {
	s.mu.Lock()
	if b != nil && s.buses[tenantID] != b {
		s.mu.Unlock()
		return
	}
	unsub := s.unsubs[tenantID]
	closeUnsub := s.closeUnsubs[tenantID]
	delete(s.unsubs, tenantID)
	delete(s.closeUnsubs, tenantID)
	delete(s.buses, tenantID)
	if lane, ok := s.lanes[tenantID]; ok {
		lane.mu.Lock()
		lane.latestPending = nil
		if !lane.running {
			delete(s.lanes, tenantID)
		}
		lane.mu.Unlock()
	}
	s.mu.Unlock()
	if unsub != nil {
		unsub()
	}
	if closeUnsub != nil {
		closeUnsub()
	}
}

func (s *Service) schedule(tenantID string, b *bus.Bus, job pendingJob) {
	job.bus = b
	s.mu.Lock()
	if s.closed || s.ctx.Err() != nil {
		s.mu.Unlock()
		return
	}
	lane, ok := s.lanes[tenantID]
	if !ok {
		lane = &tenantLane{}
		s.lanes[tenantID] = lane
	}
	lane.mu.Lock()
	if lane.running {
		cp := job
		lane.latestPending = &cp
		lane.mu.Unlock()
		s.mu.Unlock()
		return
	}
	lane.running = true
	s.wg.Add(1)
	lane.mu.Unlock()
	s.mu.Unlock()

	go s.runLane(tenantID, lane, job)
}

func (s *Service) runLane(tenantID string, lane *tenantLane, current pendingJob) {
	defer s.wg.Done()
	for {
		if s.ctx.Err() == nil {
			s.executeOne(tenantID, current.bus, current)
		}
		s.mu.Lock()
		lane.mu.Lock()
		if lane.latestPending == nil || s.ctx.Err() != nil {
			lane.latestPending = nil
			lane.running = false
			if s.lanes[tenantID] == lane {
				delete(s.lanes, tenantID)
			}
			lane.mu.Unlock()
			s.mu.Unlock()
			return
		}
		current = *lane.latestPending
		lane.latestPending = nil
		lane.mu.Unlock()
		s.mu.Unlock()
	}
}

func (s *Service) resolveTarget(ctx context.Context, tenantID, agentID string) (Target, error) {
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

func (s *Service) executeOne(tenantID string, b *bus.Bus, job pendingJob) {
	baseCtx := telemetry.ExtractMap(bus.WithCorrelationID(s.ctx, job.ev.CorrelationID), job.traceCtx)
	ctx, cancel := context.WithTimeout(baseCtx, s.timeout)
	defer cancel()

	target, err := s.resolveTarget(ctx, tenantID, job.agentID)
	if err != nil {
		s.publishFailure(tenantID, b, job, "", err)
		return
	}
	meta := UploadMeta{
		TenantID:     tenantID,
		AgentID:      job.agentID,
		ContainerID:  target.ContainerID,
		CheckpointID: job.ev.CheckpointID,
		OpType:       job.ev.OpType,
		Head:         job.ev.Head,
	}
	stored, err := s.backend.Checkpoint(ctx, target, meta)
	if err != nil {
		s.publishFailure(tenantID, b, job, target.ContainerID, err)
		return
	}
	pubCtx := telemetry.ExtractMap(bus.WithCorrelationID(context.Background(), job.ev.CorrelationID), job.traceCtx)
	if _, pubErr := bus.Publish(pubCtx, b, EventStored, job.agentID, stored); pubErr != nil && !errors.Is(pubErr, bus.ErrClosed) {
		logs.Error("checkpoint: publish stored event failed",
			logs.TraceField(pubCtx),
			zap.String("tenant", tenantID), zap.String("agent", job.agentID), zap.Error(pubErr))
	}
}

func (s *Service) publishFailure(tenantID string, b *bus.Bus, job pendingJob, containerID string, err error) {
	pubCtx := telemetry.ExtractMap(bus.WithCorrelationID(context.Background(), job.ev.CorrelationID), job.traceCtx)
	logs.Error("checkpoint: async snapshot failed",
		logs.TraceField(pubCtx),
		zap.String("tenant", tenantID),
		zap.String("agent", job.agentID),
		zap.String("container", containerID),
		zap.Uint64("checkpoint", job.ev.CheckpointID),
		zap.Error(err))
	if _, pubErr := bus.Publish(pubCtx, b, EventFailed, job.agentID, Failed{
		CheckpointID: job.ev.CheckpointID,
		OpType:       job.ev.OpType,
		ContainerID:  containerID,
		Error:        err.Error(),
	}); pubErr != nil && !errors.Is(pubErr, bus.ErrClosed) {
		logs.Error("checkpoint: publish failed event failed",
			logs.TraceField(pubCtx),
			zap.String("tenant", tenantID),
			zap.String("agent", job.agentID),
			zap.Error(pubErr))
	}
}

func (s *Service) withDefaultTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = s.ctx
	}
	if _, hasDeadline := ctx.Deadline(); hasDeadline {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, s.timeout)
}

func mergeTarget(dst, src Target) Target {
	if dst.ContainerID == "" {
		dst.ContainerID = src.ContainerID
	}
	if dst.NodeName == "" {
		dst.NodeName = src.NodeName
	}
	if dst.NodeAddr == "" {
		dst.NodeAddr = src.NodeAddr
	}
	if dst.PodName == "" {
		dst.PodName = src.PodName
	}
	if dst.PodUID == "" {
		dst.PodUID = src.PodUID
	}
	if dst.WorkspacePath == "" {
		dst.WorkspacePath = src.WorkspacePath
	}
	if dst.WorkspaceVolumeName == "" {
		dst.WorkspaceVolumeName = src.WorkspaceVolumeName
	}
	if dst.RootfsPath == "" {
		dst.RootfsPath = src.RootfsPath
	}
	return dst
}

func (s *Service) RestoreTarget(ctx context.Context, target Target) (Restored, bool, error) {
	ctx, cancel := s.withDefaultTimeout(ctx)
	defer cancel()

	if target.ContainerID == "" {
		resolved, err := s.resolveTarget(ctx, target.TenantID, target.AgentID)
		if err != nil {
			s.publishRestoreFailure(ctx, target.TenantID, target.AgentID, 0, "", err)
			return Restored{}, false, err
		}
		target = mergeTarget(target, resolved)
	}

	restored, found, err := s.backend.Restore(ctx, target)
	if err != nil {
		s.publishRestoreFailure(ctx, target.TenantID, target.AgentID, restored.CheckpointID, target.ContainerID, err)
		return Restored{}, false, err
	}
	if !found {
		return Restored{}, false, nil
	}
	evAgent := target.AgentID
	if evAgent == "" {
		evAgent = restored.AgentID
	}
	s.PublishRestored(ctx, target.TenantID, evAgent, restored)
	return restored, true, nil
}

func (s *Service) StageTarget(ctx context.Context, target Target, generation uint64) (StagedRestore, bool, error) {
	ctx, cancel := s.withDefaultTimeout(ctx)
	defer cancel()

	staged, found, err := s.backend.Stage(ctx, target, generation)
	if err != nil {
		s.publishRestoreFailure(ctx, target.TenantID, target.AgentID, staged.CheckpointID, target.ContainerID, err)
		return StagedRestore{}, false, err
	}
	return staged, found, nil
}

func (s *Service) PublishRestored(ctx context.Context, tenantID, agentID string, restored Restored) {
	if b := s.tenantBus(tenantID); b != nil {
		pubCtx := detachedEventContext(ctx)
		if _, pubErr := bus.Publish(pubCtx, b, EventRestored, agentID, restored); pubErr != nil && !errors.Is(pubErr, bus.ErrClosed) {
			logs.Error("checkpoint: publish restored event failed",
				logs.TraceField(pubCtx),
				zap.String("tenant", tenantID), zap.String("agent", agentID), zap.Error(pubErr))
		}
	}
}

func (s *Service) tenantBus(tenantID string) *bus.Bus {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buses[tenantID]
}

func (s *Service) publishRestoreFailure(ctx context.Context, tenantID, agentID string, checkpointID uint64, containerID string, err error) {
	pubCtx := detachedEventContext(ctx)
	logs.Error("checkpoint: restore failed",
		logs.TraceField(pubCtx),
		zap.String("tenant", tenantID),
		zap.String("agent", agentID),
		zap.String("container", containerID),
		zap.Uint64("checkpoint", checkpointID),
		zap.Error(err))
	if b := s.tenantBus(tenantID); b != nil {
		if _, pubErr := bus.Publish(pubCtx, b, EventRestoreFailed, agentID, RestoreFailed{
			CheckpointID: checkpointID,
			ContainerID:  containerID,
			Error:        err.Error(),
		}); pubErr != nil && !errors.Is(pubErr, bus.ErrClosed) {
			logs.Error("checkpoint: publish restore_failed event failed",
				logs.TraceField(pubCtx),
				zap.String("tenant", tenantID),
				zap.String("agent", agentID),
				zap.Error(pubErr))
		}
	}
}

func detachedEventContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return context.WithoutCancel(ctx)
}

// Close cancels in-flight checkpoints, unsubscribes all attached tenant buses,
// and waits for background workers to exit.
func (s *Service) Close() error {
	s.mu.Lock()
	s.closed = true
	s.cancel()
	unsubs := make([]func(), 0, len(s.unsubs)+len(s.closeUnsubs))
	for _, fn := range s.unsubs {
		if fn != nil {
			unsubs = append(unsubs, fn)
		}
	}
	for _, fn := range s.closeUnsubs {
		if fn != nil {
			unsubs = append(unsubs, fn)
		}
	}
	clear(s.unsubs)
	clear(s.closeUnsubs)
	clear(s.buses)
	clear(s.lanes)
	s.mu.Unlock()

	for _, fn := range unsubs {
		fn()
	}
	s.wg.Wait()
	return nil
}
