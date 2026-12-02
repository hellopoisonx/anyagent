package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/telemetry"
	"anyagent/pkg/webproto/rpc"
)

type queuedFrame struct {
	typ           bus.Type
	agentID       string
	correlationID string
	traceCtx      map[string]string
	payload       json.RawMessage
	attempts      int
}

type tenantBridge struct {
	tenantID   string
	local      *bus.Bus
	maxPending int
	metrics    *sandboxMetrics

	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.Mutex
	status     Status
	outQ       []queuedFrame
	wake       chan struct{}
	lossCh     chan string
	stateC     chan struct{}
	closed     bool
	closeUnsub func()

	unsubs []func()
	done   chan struct{}
}

func newTenantBridge(tenantID string, localBus *bus.Bus, maxPending int, metrics *sandboxMetrics) *tenantBridge {
	ctx, cancel := context.WithCancel(context.Background())
	return &tenantBridge{
		tenantID:   tenantID,
		local:      localBus,
		maxPending: maxPending,
		metrics:    metrics,
		ctx:        ctx,
		cancel:     cancel,
		status: Status{
			TenantID:    tenantID,
			State:       StateBooting,
			SandboxName: SandboxName(tenantID),
			UpdatedAt:   time.Now().UTC(),
		},
		wake:   make(chan struct{}, 1),
		lossCh: make(chan string, 1),
		stateC: make(chan struct{}),
		done:   make(chan struct{}),
	}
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

	b.publishState(prev, snap, reason)
}

func (b *tenantBridge) emitState(prev, next State, reason string) {
	snap := b.snapshot()
	snap.State = next
	b.publishState(prev, snap, reason)
}

func (b *tenantBridge) publishState(prev State, snap Status, reason string) {
	b.metrics.stateTransitions.Add(context.Background(), 1, metric.WithAttributes(
		attribute.String("anyagent.tenant_id", snap.TenantID),
		attribute.String("sandbox.state", string(snap.State)),
	))
	if _, err := bus.Publish(context.Background(), b.local, EventStateChanged, "", StateChanged{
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
	}); err != nil && !errors.Is(err, bus.ErrClosed) {
		logs.Warn("sandbox: publish state transition failed",
			zap.String("tenant", snap.TenantID),
			zap.String("state", string(snap.State)),
			zap.Error(err))
	}
}

func (b *tenantBridge) replyFrameError(f queuedFrame, status int, msg string) {
	if f.correlationID == "" {
		return
	}
	if err := rpc.ReplyErr(telemetry.ExtractMap(context.Background(), f.traceCtx), b.local, f.correlationID, status, msg); err != nil && !errors.Is(err, bus.ErrClosed) {
		logs.Warn("sandbox: publish error reply failed",
			zap.String("tenant", b.tenantID),
			zap.String("type", string(f.typ)),
			zap.String("correlation_id", f.correlationID),
			zap.Int("status", status),
			zap.Error(err))
	}
}

func (b *tenantBridge) enqueue(f queuedFrame) {
	b.mu.Lock()
	if b.closed {
		errMsg := b.status.LastError
		b.mu.Unlock()
		if errMsg == "" {
			errMsg = "sandbox closed"
		}
		b.replyFrameError(f, http.StatusServiceUnavailable, errMsg)
		return
	}
	if b.maxPending > 0 && len(b.outQ) >= b.maxPending {
		b.mu.Unlock()
		b.metrics.droppedFrames.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("anyagent.tenant_id", b.tenantID),
			attribute.String("bus.event.type", string(f.typ)),
		))
		logs.Warn("sandbox: outbound queue full; dropping frame",
			zap.String("tenant", b.tenantID),
			zap.String("type", string(f.typ)),
			zap.Int("max_pending", b.maxPending))
		b.replyFrameError(f, http.StatusServiceUnavailable, "sandbox outbound queue full")
		return
	}
	b.outQ = append(b.outQ, f)
	b.mu.Unlock()
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *tenantBridge) pop() (queuedFrame, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.outQ) == 0 {
		return queuedFrame{}, false
	}
	item := b.outQ[0]
	b.outQ[0] = queuedFrame{}
	b.outQ = b.outQ[1:]
	if len(b.outQ) == 0 {
		b.outQ = nil
	}
	return item, true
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

func (b *tenantBridge) drainAndClose() []queuedFrame {
	b.mu.Lock()
	pending := b.outQ
	b.outQ = nil
	b.closed = true
	b.mu.Unlock()
	return pending
}

func (b *tenantBridge) setCloseUnsub(fn func()) bool {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		fn()
		return false
	}
	b.closeUnsub = fn
	b.mu.Unlock()
	return true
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
