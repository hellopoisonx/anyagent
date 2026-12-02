package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr/event"
	"anyagent/pkg/logs"
	"anyagent/pkg/telemetry"
	"anyagent/pkg/webproto/rpc"
)

const (
	DefaultMaxPendingFrames    = 1024
	DefaultMaxRecoveryAttempts = 5
	DefaultRecoveryBackoff     = 100 * time.Millisecond
	maxRecoveryBackoff         = 30 * time.Second
	DefaultHealthySoakDuration = 30 * time.Second
	DefaultMaxFrameRetries     = 3
)

type sandboxMetrics struct {
	stateTransitions metric.Int64Counter
	droppedFrames    metric.Int64Counter
}

func newSandboxMetrics(meter metric.Meter) sandboxMetrics {
	st, _ := meter.Int64Counter("anyagent.sandbox.state.transitions",
		metric.WithDescription("Total tenant sandbox lifecycle state transitions"))
	df, _ := meter.Int64Counter("anyagent.sandbox.frames.dropped",
		metric.WithDescription("Outbound bus frames dropped due to full sandbox queue"))
	return sandboxMetrics{stateTransitions: st, droppedFrames: df}
}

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

// Restorer coordinates checkpoint restoration when recovering a tenant sandbox
// onto a replacement pod/node.
//
// In cold-pod (direct Sandbox CR) mode, Prepare is invoked before creating the
// replacement Sandbox CR: returning a non-nil *RestoreSpec provisions the pod
// with pre-start restore hints and invokes the optional finalize callback once
// the pod reaches Ready (skipping Restore); returning a nil *RestoreSpec falls
// back to post-start Restore.
//
// In warm-pool (SandboxClaim) mode, pre-start restore hints are not supported
// because claims adopt pre-started pods, so Prepare is skipped and recovery
// always runs post-start Restore once the claimed pod reaches Ready.
type Restorer interface {
	// Prepare optionally stages a pre-start restore in cold-pod mode before
	// creating the replacement Sandbox CR.
	Prepare(ctx context.Context, tenantID, deadNode string, nextGen uint64) (*RestoreSpec, func(context.Context, RestoreTarget), error)
	// Restore runs post-start on the replacement pod in warm-pool mode or when
	// Prepare returns a nil RestoreSpec in cold-pod mode.
	Restore(ctx context.Context, target RestoreTarget) error
}

var outboundPatterns = append(rpc.WebOutboundPatterns(), "config.*")

var inboundPatterns = append(rpc.WebInboundPatterns(), event.EventContextCheckpointed)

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

type Options struct {
	K8s                 *K8sClient
	ReadyTimeout        time.Duration
	PollInterval        time.Duration
	HealthInterval      time.Duration
	MaxPendingFrames    int
	MaxRecoveryAttempts int
	RecoveryBackoff     time.Duration
	HealthySoakDuration time.Duration
	MaxFrameRetries     int
	Restorer            Restorer
	DialOptions         []bus.ClientOption
}

type Manager struct {
	opts    Options
	metrics sandboxMetrics

	mu      sync.Mutex
	closed  bool
	bridges map[string]*tenantBridge
}

func NewManager(opts Options) (*Manager, error) {
	if opts.K8s == nil {
		return nil, errors.New("sandbox: Options.K8s is required")
	}
	if opts.ReadyTimeout <= 0 {
		opts.ReadyTimeout = 60 * time.Second
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 200 * time.Millisecond
	}
	if opts.HealthInterval == 0 {
		opts.HealthInterval = 2 * time.Second
	}
	if opts.MaxPendingFrames <= 0 {
		opts.MaxPendingFrames = DefaultMaxPendingFrames
	}
	if opts.MaxRecoveryAttempts <= 0 {
		opts.MaxRecoveryAttempts = DefaultMaxRecoveryAttempts
	}
	if opts.RecoveryBackoff <= 0 {
		opts.RecoveryBackoff = DefaultRecoveryBackoff
	}
	if opts.HealthySoakDuration <= 0 {
		opts.HealthySoakDuration = DefaultHealthySoakDuration
	}
	if opts.MaxFrameRetries <= 0 {
		opts.MaxFrameRetries = DefaultMaxFrameRetries
	}
	opts.DialOptions = append([]bus.ClientOption(nil), opts.DialOptions...)
	return &Manager{
		opts:    opts,
		metrics: newSandboxMetrics(otel.Meter("anyagent/sandbox")),
		bridges: make(map[string]*tenantBridge),
	}, nil
}

func (m *Manager) AttachManager(buses *bus.Manager) {
	buses.OnCloseTenant(m.CloseTenant)
	buses.OnTenant(func(tenantID string, b *bus.Bus) {
		m.AttachTenant(tenantID, b)
	})
}

func (m *Manager) Status(tenantID string) (Status, bool) {
	m.mu.Lock()
	br, ok := m.bridges[tenantID]
	m.mu.Unlock()
	if !ok {
		return Status{}, false
	}
	return br.snapshot(), true
}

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
func (m *Manager) AttachTenant(tenantID string, localBus *bus.Bus) func() {
	if localBus == nil || bus.ValidateTenantID(tenantID) != nil {
		panic("sandbox: AttachTenant: valid tenantID and non-nil bus required")
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return func() {}
	}
	var prev *tenantBridge
	if existing, exists := m.bridges[tenantID]; exists {
		if existing.local == localBus {
			m.mu.Unlock()
			return func() { m.detachBridge(tenantID, existing) }
		}
		prev = existing
		delete(m.bridges, tenantID)
	}
	br := newTenantBridge(tenantID, localBus, m.opts.MaxPendingFrames, &m.metrics)
	for _, pat := range outboundPatterns {
		unsub, err := bus.Subscribe[json.RawMessage](br.ctx, localBus, pat, func(subCtx context.Context, e bus.Event[json.RawMessage]) error {
			br.enqueue(queuedFrame{
				typ:           e.Type,
				agentID:       e.AgentID,
				correlationID: e.CorrelationID,
				traceCtx:      telemetry.InjectMap(subCtx),
				payload:       append(json.RawMessage(nil), e.Payload...),
			})
			return nil
		})
		if err != nil {
			for _, u := range br.unsubs {
				u()
			}
			br.cancel()
			m.mu.Unlock()
			if prev != nil {
				m.stopBridge(prev)
			}
			if !errors.Is(err, bus.ErrClosed) && !errors.Is(err, context.Canceled) {
				logs.Error("sandbox: subscribe local bus failed",
					zap.String("tenant", tenantID), zap.String("pattern", pat), zap.Error(err))
			}
			return func() {}
		}
		br.unsubs = append(br.unsubs, unsub)
	}
	m.bridges[tenantID] = br
	m.mu.Unlock()

	if prev != nil {
		m.stopBridge(prev)
	}

	// Defer close-hook detach until runBridge is ready to own br.done so a
	// synchronous OnClose callback on an already-closed bus cannot deadlock
	// waiting on <-br.done before runBridge starts.
	var closeState atomic.Int32 // 0=attaching, 1=attached, 2=closed-during-attach
	unregClose := localBus.OnClose(func() {
		if closeState.CompareAndSwap(0, 2) {
			return
		}
		m.detachBridge(tenantID, br)
	})
	if !br.setCloseUnsub(unregClose) {
		close(br.done)
		return func() {}
	}
	if !closeState.CompareAndSwap(0, 1) {
		close(br.done)
		m.detachBridge(tenantID, br)
		return func() {}
	}
	if br.ctx.Err() == nil {
		br.emitState("", StateBooting, "initial provisioning")
	}
	go m.runBridge(br)
	return func() { m.detachBridge(tenantID, br) }
}

func (m *Manager) stopBridge(br *tenantBridge) {
	for _, u := range br.unsubs {
		u()
	}
	br.mu.Lock()
	br.closed = true
	closeUnsub := br.closeUnsub
	br.closeUnsub = nil
	br.mu.Unlock()
	if closeUnsub != nil {
		closeUnsub()
	}
	br.cancel()
	<-br.done
	br.setState(StateClosed, "tenant closed", nil)
}

func (m *Manager) detachBridge(tenantID string, br *tenantBridge) {
	m.mu.Lock()
	if m.bridges[tenantID] != br {
		m.mu.Unlock()
		return
	}
	delete(m.bridges, tenantID)
	m.mu.Unlock()
	m.stopBridge(br)
}

func (m *Manager) deleteTenantSandbox(tenantID string) {
	delCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.opts.K8s.deleteSandbox(delCtx, tenantID); err != nil {
		logs.Error("sandbox: delete k8s Sandbox failed",
			zap.String("tenant", tenantID), zap.Error(err))
	}
}

func (m *Manager) CloseTenant(tenantID string) {
	m.mu.Lock()
	br, ok := m.bridges[tenantID]
	delete(m.bridges, tenantID)
	m.mu.Unlock()
	if ok {
		m.stopBridge(br)
	}
	m.deleteTenantSandbox(tenantID)
}

func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	bridges := make(map[string]*tenantBridge, len(m.bridges))
	for tid, br := range m.bridges {
		bridges[tid] = br
		delete(m.bridges, tid)
	}
	m.mu.Unlock()
	for tid, br := range bridges {
		m.stopBridge(br)
		m.deleteTenantSandbox(tid)
	}
	return nil
}
