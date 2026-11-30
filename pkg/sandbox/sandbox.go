package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr"
	"anyagent/pkg/logs"
)

// State represents the lifecycle state of a tenant's gVisor sandbox.
type State string

const (
	StateBooting   State = "booting"
	StateRunning   State = "running"
	StateNodeLost  State = "node_lost"
	StateRestoring State = "restoring"
	StateFailed    State = "failed"
	StateClosed    State = "closed"
)

// EventStateChanged is published on a tenant's local bus whenever its sandbox
// transitions between lifecycle states.
const EventStateChanged bus.Type = "sandbox.state_changed"

// StateChanged is the payload of EventStateChanged.
type StateChanged struct {
	TenantID      string    `json:"tenantID"`
	Previous      State     `json:"previous"`
	State         State     `json:"state"`
	SandboxName   string    `json:"sandboxName,omitempty"`
	PodName       string    `json:"podName,omitempty"`
	NodeName      string    `json:"nodeName,omitempty"`
	ContainerID   string    `json:"containerID,omitempty"`
	Endpoint      string    `json:"endpoint,omitempty"`
	Generation    uint64    `json:"generation"`
	RecoveryCount uint64    `json:"recoveryCount"`
	Reason        string    `json:"reason,omitempty"`
	UpdatedAt     time.Time `json:"updatedAt"`
}

// Status captures the current sandbox state and backing Pod/Node identity for a tenant.
type Status struct {
	TenantID      string    `json:"tenantID"`
	State         State     `json:"state"`
	SandboxName   string    `json:"sandboxName,omitempty"`
	PodName       string    `json:"podName,omitempty"`
	NodeName      string    `json:"nodeName,omitempty"`
	ContainerID   string    `json:"containerID,omitempty"`
	Endpoint      string    `json:"endpoint,omitempty"`
	Generation    uint64    `json:"generation"`
	RecoveryCount uint64    `json:"recoveryCount"`
	LastError     string    `json:"lastError,omitempty"`
	UpdatedAt     time.Time `json:"updatedAt"`
}

type RestoreTarget struct {
	TenantID    string
	SandboxName string
	PodName     string
	PodUID      string
	NodeName    string
	HostIP      string
	ContainerID string
	Endpoint    string
	Generation  uint64
}

type RestoreHook func(ctx context.Context, target RestoreTarget) error

type PrepareRestoreHook func(ctx context.Context, tenantID, deadNode string, nextGen uint64) (spec *RestoreSpec, onReady func(target RestoreTarget), err error)

var outboundPatterns = []string{
	"web.session.*",
	string(bus.EventRunStart),
	string(bus.EventRunCancel),
	"web.approval.*",
	"config.*",
}

var inboundPatterns = []string{
	string(bus.EventReply),
	string(bus.EventRunFrame),
	string(ctxmgr.EventContextCheckpointed),
}

func init() {
	for _, out := range outboundPatterns {
		for _, in := range inboundPatterns {
			if busPatternsOverlap(out, in) {
				panic(fmt.Sprintf("sandbox: overlapping bridge patterns %q and %q", out, in))
			}
		}
	}
}

func busPatternsOverlap(a, b string) bool {
	if a == "*" || b == "*" || a == b {
		return true
	}
	if p, ok := strings.CutSuffix(a, "*"); ok && strings.HasPrefix(b, p) {
		return true
	}
	if p, ok := strings.CutSuffix(b, "*"); ok && strings.HasPrefix(a, p) {
		return true
	}
	return false
}

type queuedFrame struct {
	typ     bus.Type
	agentID string
	traceID string
	payload json.RawMessage
}

type tenantBridge struct {
	tenantID string
	local    *bus.Bus

	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex
	status Status
	outQ   []queuedFrame
	wake   chan struct{}
	lossCh chan string
	stateC chan struct{}
	closed bool

	unsubs []func()
	done   chan struct{}
}

type Options struct {
	K8s            *K8sClient
	ReadyTimeout   time.Duration
	PollInterval   time.Duration
	HealthInterval time.Duration // 0 defaults to 2s; negative disables periodic K8s health checks
	PrepareRestore PrepareRestoreHook
	Restore        RestoreHook
	DialOptions    []bus.ClientOption
}

type Manager struct {
	k8s            *K8sClient
	readyTimeout   time.Duration
	pollInterval   time.Duration
	healthInterval time.Duration
	prepareRestore PrepareRestoreHook
	restore        RestoreHook
	dialOpts       []bus.ClientOption

	mu      sync.Mutex
	bridges map[string]*tenantBridge
}

func NewManager(opts Options) (*Manager, error) {
	if opts.K8s == nil {
		return nil, errors.New("sandbox: Options.K8s is required")
	}
	rt := opts.ReadyTimeout
	if rt <= 0 {
		rt = 60 * time.Second
	}
	pi := opts.PollInterval
	if pi <= 0 {
		pi = 200 * time.Millisecond
	}
	hi := opts.HealthInterval
	if hi == 0 {
		hi = 2 * time.Second
	}
	return &Manager{
		k8s:            opts.K8s,
		readyTimeout:   rt,
		pollInterval:   pi,
		healthInterval: hi,
		prepareRestore: opts.PrepareRestore,
		restore:        opts.Restore,
		dialOpts:       opts.DialOptions,
		bridges:        make(map[string]*tenantBridge),
	}, nil
}

// AttachManager wires Manager into buses so tenant creation provisions a
// gVisor Sandbox and tenant teardown deletes it.
func (m *Manager) AttachManager(buses *bus.Manager) {
	buses.OnTenant(m.AttachTenant)
	buses.OnCloseTenant(m.CloseTenant)
}

// ContainerID resolves the running gVisor container ID for tenantID, matching
// checkpoint.ContainerResolver.
func (m *Manager) ContainerID(ctx context.Context, tenantID, _ string) (string, error) {
	return m.k8s.ResolveContainerID(ctx, tenantID)
}

// Status returns a snapshot of tenantID's sandbox lifecycle state.
func (m *Manager) Status(tenantID string) (Status, bool) {
	m.mu.Lock()
	br, ok := m.bridges[tenantID]
	m.mu.Unlock()
	if !ok {
		return Status{}, false
	}
	return br.snapshot(), true
}

// Statuses returns lifecycle snapshots for all active tenant sandboxes.
func (m *Manager) Statuses() []Status {
	m.mu.Lock()
	list := make([]*tenantBridge, 0, len(m.bridges))
	for _, br := range m.bridges {
		list = append(list, br)
	}
	m.mu.Unlock()
	out := make([]Status, 0, len(list))
	for _, br := range list {
		out = append(out, br.snapshot())
	}
	return out
}

// RecoverTenant signals a node/sandbox failure for tenantID and waits until
// the sandbox completes state recovery (reaches StateRunning at a newer
// generation, StateFailed, or StateClosed) or ctx expires.
func (m *Manager) RecoverTenant(ctx context.Context, tenantID, reason string) error {
	m.mu.Lock()
	br, ok := m.bridges[tenantID]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("sandbox: unknown tenant %q", tenantID)
	}
	if reason == "" {
		reason = "manual recovery requested"
	}
	startGen := br.snapshot().Generation
	br.triggerLoss(reason)
	for {
		cur, watch := br.watchState()
		if cur.State == StateClosed {
			return errors.New("sandbox: tenant closed during recovery")
		}
		if cur.State == StateFailed {
			return fmt.Errorf("sandbox: recovery failed: %s", cur.LastError)
		}
		if cur.State == StateRunning && cur.Generation > startGen {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-watch:
		}
	}
}

// AttachTenant immediately buffers outbound events on localBus and spawns a
// background bridge that boots/dials and supervises the tenant's gVisor Sandbox Pod.
func (m *Manager) AttachTenant(tenantID string, localBus *bus.Bus) {
	m.mu.Lock()
	if _, exists := m.bridges[tenantID]; exists {
		m.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	now := time.Now().UTC()
	br := &tenantBridge{
		tenantID: tenantID,
		local:    localBus,
		ctx:      ctx,
		cancel:   cancel,
		status: Status{
			TenantID:    tenantID,
			State:       StateBooting,
			SandboxName: SandboxName(tenantID),
			UpdatedAt:   now,
		},
		wake:   make(chan struct{}, 1),
		lossCh: make(chan string, 1),
		stateC: make(chan struct{}),
		done:   make(chan struct{}),
	}
	for _, pat := range outboundPatterns {
		unsub := bus.Subscribe[json.RawMessage](localBus, pat, func(_ context.Context, e bus.Event[json.RawMessage]) error {
			br.enqueue(queuedFrame{
				typ:     e.Type,
				agentID: e.AgentID,
				traceID: e.TraceID,
				payload: append(json.RawMessage(nil), e.Payload...),
			})
			return nil
		})
		br.unsubs = append(br.unsubs, unsub)
	}
	m.bridges[tenantID] = br
	m.mu.Unlock()

	br.emitState("", StateBooting, "initial provisioning")
	go m.runBridge(br)
}

func (b *tenantBridge) snapshot() Status {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.status
}

func (b *tenantBridge) watchState() (Status, <-chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.status, b.stateC
}

func (b *tenantBridge) setState(next State, reason string, update func(*Status)) {
	b.mu.Lock()
	prev := b.status.State
	if update != nil {
		update(&b.status)
	}
	b.status.State = next
	b.status.UpdatedAt = time.Now().UTC()
	snap := b.status
	close(b.stateC)
	b.stateC = make(chan struct{})
	b.mu.Unlock()

	b.emitStateLocked(prev, snap, reason)
}

func (b *tenantBridge) emitState(prev, next State, reason string) {
	snap := b.snapshot()
	snap.State = next
	b.emitStateLocked(prev, snap, reason)
}

func (b *tenantBridge) emitStateLocked(prev State, snap Status, reason string) {
	if b.local == nil {
		return
	}
	_, _ = bus.Publish(b.local, context.Background(), EventStateChanged, "", StateChanged{
		TenantID:      snap.TenantID,
		Previous:      prev,
		State:         snap.State,
		SandboxName:   snap.SandboxName,
		PodName:       snap.PodName,
		NodeName:      snap.NodeName,
		ContainerID:   snap.ContainerID,
		Endpoint:      snap.Endpoint,
		Generation:    snap.Generation,
		RecoveryCount: snap.RecoveryCount,
		Reason:        reason,
		UpdatedAt:     snap.UpdatedAt,
	})
}

func (b *tenantBridge) enqueue(f queuedFrame) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.outQ = append(b.outQ, f)
	b.mu.Unlock()
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *tenantBridge) prepend(f queuedFrame) {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.outQ = append([]queuedFrame{f}, b.outQ...)
	b.mu.Unlock()
}

func (b *tenantBridge) clearPendingLoss() {
	select {
	case <-b.lossCh:
	default:
	}
}

func (b *tenantBridge) triggerLoss(reason string) {
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed || b.ctx.Err() != nil {
		return
	}
	select {
	case b.lossCh <- reason:
	default:
	}
}

func (m *Manager) runBridge(br *tenantBridge) {
	defer close(br.done)

	recovering := false
	lossReason := ""

	for {
		if br.ctx.Err() != nil {
			return
		}
		prev := br.snapshot()
		remote, unsubs, ok := m.provisionAndConnect(br, recovering, prev, lossReason)
		if !ok {
			return
		}

		lost, reason := m.serveBridge(br, remote, unsubs)
		if !lost || br.ctx.Err() != nil {
			return
		}

		recovering = true
		lossReason = reason
		br.setState(StateNodeLost, reason, func(s *Status) {
			s.LastError = reason
		})
	}
}

func (m *Manager) provisionAndConnect(br *tenantBridge, recovering bool, prev Status, lossReason string) (*bus.Bus, []func(), bool) {
	if recovering {
		inspectCtx, inspectCancel := context.WithTimeout(br.ctx, m.readyTimeout)
		curSnap, inspectErr := m.k8s.InspectSandbox(inspectCtx, br.tenantID)
		inspectCancel()

		sameDeadTarget := (prev.ContainerID != "" && curSnap.ContainerID == prev.ContainerID) ||
			(prev.PodName != "" && curSnap.PodName == prev.PodName) ||
			(prev.Endpoint != "" && curSnap.Endpoint == prev.Endpoint)
		if inspectErr != nil || !curSnap.Healthy || sameDeadTarget {
			delCtx, delCancel := context.WithTimeout(br.ctx, m.readyTimeout)
			delErr := m.k8s.DeleteAndWaitGone(delCtx, br.tenantID, m.pollInterval)
			delCancel()
			if delErr != nil {
				if br.ctx.Err() == nil {
					br.setState(StateFailed, delErr.Error(), func(s *Status) { s.LastError = delErr.Error() })
					m.failQueuedRequests(br, delErr)
				}
				return nil, nil, false
			}
		}
		br.setState(StateRestoring, lossReason, func(s *Status) {
			s.LastError = lossReason
		})
	}
	nextGen := prev.Generation + 1
	var (
		restoreSpec    *RestoreSpec
		onShimRestored func(RestoreTarget)
	)
	if recovering && m.prepareRestore != nil && m.k8s.warmPoolName == "" {
		prepCtx, prepCancel := context.WithTimeout(br.ctx, m.readyTimeout)
		spec, cb, prepErr := m.prepareRestore(prepCtx, br.tenantID, prev.NodeName, nextGen)
		prepCancel()
		if prepErr != nil {
			if br.ctx.Err() == nil {
				br.setState(StateFailed, prepErr.Error(), func(s *Status) { s.LastError = prepErr.Error() })
				m.failQueuedRequests(br, prepErr)
			}
			return nil, nil, false
		}
		restoreSpec = spec
		onShimRestored = cb
	}

	bootCtx, bootCancel := context.WithTimeout(br.ctx, m.readyTimeout)
	endpoint, err := m.k8s.WaitReadyWithRestore(bootCtx, br.tenantID, m.pollInterval, restoreSpec)
	bootCancel()
	if err != nil {
		if br.ctx.Err() == nil {
			br.setState(StateFailed, err.Error(), func(s *Status) { s.LastError = err.Error() })
			m.failQueuedRequests(br, err)
		}
		return nil, nil, false
	}

	snapCtx, snapCancel := context.WithTimeout(br.ctx, m.readyTimeout)
	snap, snapErr := m.k8s.InspectSandbox(snapCtx, br.tenantID)
	if snapErr != nil || snap.ContainerID == "" {
		if cid, cidErr := m.k8s.ResolveContainerID(snapCtx, br.tenantID); cidErr == nil {
			snap.ContainerID = cid
		}
	}
	snapCancel()
	if snap.SandboxName == "" {
		snap.SandboxName = SandboxName(br.tenantID)
	}
	if snap.Endpoint == "" {
		snap.Endpoint = endpoint
	}

	target := RestoreTarget{
		TenantID:    br.tenantID,
		SandboxName: snap.SandboxName,
		PodName:     snap.PodName,
		PodUID:      snap.PodUID,
		NodeName:    snap.NodeName,
		HostIP:      snap.HostIP,
		ContainerID: snap.ContainerID,
		Endpoint:    endpoint,
		Generation:  nextGen,
	}
	if restoreSpec != nil {
		if onShimRestored != nil {
			onShimRestored(target)
		}
	} else if recovering && m.restore != nil {
		restoreCtx, restoreCancel := context.WithTimeout(br.ctx, m.readyTimeout)
		rErr := m.restore(restoreCtx, target)
		restoreCancel()
		if rErr != nil {
			if br.ctx.Err() == nil {
				br.setState(StateFailed, rErr.Error(), func(s *Status) { s.LastError = rErr.Error() })
				m.failQueuedRequests(br, rErr)
			}
			return nil, nil, false
		}
	}
	var expectedClose atomic.Bool
	dialOpts := make([]bus.ClientOption, 0, len(m.dialOpts)+1)
	dialOpts = append(dialOpts, m.dialOpts...)
	dialOpts = append(dialOpts, bus.WithDisconnectHook(func(err error) {
		if expectedClose.Load() {
			return
		}
		br.triggerLoss("worker stream disconnected: " + err.Error())
	}))

	dialCtx, dialCancel := context.WithTimeout(br.ctx, m.readyTimeout)
	remote, err := bus.DialTenant(dialCtx, endpoint, br.tenantID, dialOpts...)
	dialCancel()
	if err != nil {
		if br.ctx.Err() == nil {
			br.setState(StateFailed, err.Error(), func(s *Status) { s.LastError = err.Error() })
			m.failQueuedRequests(br, err)
		}
		return nil, nil, false
	}

	var remoteUnsubs []func()
	for _, pat := range inboundPatterns {
		u := bus.Subscribe[json.RawMessage](remote, pat, func(_ context.Context, e bus.Event[json.RawMessage]) error {
			_, pubErr := bus.PublishRaw(br.local, bus.WithTrace(context.Background(), e.TraceID), e.Type, e.AgentID, e.Payload)
			if errors.Is(pubErr, bus.ErrClosed) {
				return nil
			}
			return pubErr
		})
		remoteUnsubs = append(remoteUnsubs, u)
	}
	cleanup := func() {
		expectedClose.Store(true)
		for _, u := range remoteUnsubs {
			u()
		}
		_ = remote.Close()
	}

	br.clearPendingLoss()

	reason := "sandbox ready"
	if recovering {
		reason = "recovered execution state"
	}
	br.setState(StateRunning, reason, func(s *Status) {
		s.SandboxName = snap.SandboxName
		s.PodName = snap.PodName
		s.NodeName = snap.NodeName
		s.ContainerID = snap.ContainerID
		s.Endpoint = endpoint
		s.Generation = nextGen
		if recovering {
			s.RecoveryCount++
		}
		s.LastError = ""
	})
	return remote, []func(){cleanup}, true
}

func (m *Manager) serveBridge(br *tenantBridge, remote *bus.Bus, cleanups []func()) (bool, string) {
	defer func() {
		for _, fn := range cleanups {
			fn()
		}
	}()

	flush := func() (bool, string) {
		for {
			br.mu.Lock()
			if len(br.outQ) == 0 {
				br.mu.Unlock()
				return true, ""
			}
			item := br.outQ[0]
			br.outQ = br.outQ[1:]
			br.mu.Unlock()

			if _, err := bus.PublishRaw(remote, bus.WithTrace(br.ctx, item.traceID), item.typ, item.agentID, item.payload); err != nil {
				if br.ctx.Err() != nil {
					return false, ""
				}
				if isNonRetryableBusErr(err) {
					logs.Error("sandbox: outbound publish rejected",
						zap.String("tenant", br.tenantID), zap.String("type", string(item.typ)), zap.Error(err))
					if item.traceID != "" {
						_ = bus.Reply(br.local, item.traceID, http.StatusBadGateway, struct{}{}, err.Error())
					}
					continue
				}
				br.prepend(item)
				return false, "outbound publish failed: " + err.Error()
			}
		}
	}

	if ok, reason := flush(); !ok {
		return reason != "", reason
	}

	var healthC <-chan time.Time
	if m.healthInterval > 0 {
		ticker := time.NewTicker(m.healthInterval)
		defer ticker.Stop()
		healthC = ticker.C
	}

	for {
		select {
		case <-br.ctx.Done():
			return false, ""
		case reason := <-br.lossCh:
			return true, reason
		case <-br.wake:
			if ok, reason := flush(); !ok {
				return reason != "", reason
			}
		case <-healthC:
			if reason, lost := m.checkHealth(br); lost {
				return true, reason
			}
		}
	}
}

func (m *Manager) checkHealth(br *tenantBridge) (string, bool) {
	cur := br.snapshot()
	checkCtx, cancel := context.WithTimeout(br.ctx, m.readyTimeout)
	snap, err := m.k8s.InspectSandbox(checkCtx, br.tenantID)
	cancel()
	if err != nil {
		return "", false
	}
	if !snap.Healthy {
		if snap.Reason == "" {
			return "sandbox unhealthy", true
		}
		return snap.Reason, true
	}
	if cur.ContainerID != "" && snap.ContainerID != "" && snap.ContainerID != cur.ContainerID {
		return fmt.Sprintf("sandbox container replaced (%s -> %s)", cur.ContainerID, snap.ContainerID), true
	}
	if cur.PodName != "" && snap.PodName != "" && snap.PodName != cur.PodName {
		return fmt.Sprintf("sandbox pod replaced (%s -> %s)", cur.PodName, snap.PodName), true
	}
	if cur.NodeName != "" && snap.NodeName != "" && snap.NodeName != cur.NodeName {
		return fmt.Sprintf("sandbox node changed (%s -> %s)", cur.NodeName, snap.NodeName), true
	}
	if cur.Endpoint != "" && snap.Endpoint != "" && snap.Endpoint != cur.Endpoint {
		return fmt.Sprintf("sandbox endpoint changed (%s -> %s)", cur.Endpoint, snap.Endpoint), true
	}
	return "", false
}

func isNonRetryableBusErr(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeInvalidArgument,
		connect.CodePermissionDenied,
		connect.CodeUnauthenticated,
		connect.CodeNotFound,
		connect.CodeAlreadyExists,
		connect.CodeFailedPrecondition:
		return true
	default:
		return false
	}
}

func (m *Manager) failQueuedRequests(br *tenantBridge, cause error) {
	if br.ctx.Err() == nil {
		logs.Error("sandbox: tenant sandbox bootstrap failed",
			zap.String("tenant", br.tenantID), zap.Error(cause))
	}
	br.mu.Lock()
	pending := br.outQ
	br.outQ = nil
	br.closed = true
	br.mu.Unlock()
	for _, item := range pending {
		if item.traceID != "" {
			_ = bus.Reply(br.local, item.traceID, http.StatusServiceUnavailable, struct{}{}, cause.Error())
		}
	}
}

// CloseTenant tears down the tenant's bus bridge and deletes its k8s Sandbox.
func (m *Manager) CloseTenant(tenantID string) {
	m.mu.Lock()
	br, ok := m.bridges[tenantID]
	delete(m.bridges, tenantID)
	m.mu.Unlock()
	if ok {
		for _, u := range br.unsubs {
			u()
		}
		br.mu.Lock()
		br.closed = true
		br.mu.Unlock()
		br.cancel()
		<-br.done
		br.setState(StateClosed, "tenant closed", nil)
	}
	delCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.k8s.DeleteSandbox(delCtx, tenantID); err != nil {
		logs.Error("sandbox: delete k8s Sandbox failed",
			zap.String("tenant", tenantID), zap.Error(err))
	}
}

// Close stops all active tenant bridges and deletes their Sandboxes.
func (m *Manager) Close() error {
	m.mu.Lock()
	ids := make([]string, 0, len(m.bridges))
	for tid := range m.bridges {
		ids = append(ids, tid)
	}
	m.mu.Unlock()
	for _, tid := range ids {
		m.CloseTenant(tid)
	}
	return nil
}
