package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/telemetry"
)

func (m *Manager) recoveryDelay(attempt int) time.Duration {
	delay := m.opts.RecoveryBackoff
	for i := 1; i < attempt && delay < maxRecoveryBackoff; i++ {
		delay *= 2
	}
	if delay > maxRecoveryBackoff {
		delay = maxRecoveryBackoff
	}
	return delay
}

func (m *Manager) runBridge(br *tenantBridge) {
	defer close(br.done)

	recovering := false
	lossReason := ""
	consecutiveRecoveries := 0

	for {
		if br.ctx.Err() != nil {
			return
		}
		prev := br.snapshot()
		remote, cleanup, ok := m.provisionAndConnect(br, recovering, prev, lossReason)
		if !ok {
			return
		}
		connectedAt := time.Now()

		lost, reason := m.serveBridge(br, remote, cleanup)
		if !lost || br.ctx.Err() != nil {
			return
		}

		if time.Since(connectedAt) >= m.opts.HealthySoakDuration {
			consecutiveRecoveries = 0
		}
		consecutiveRecoveries++
		if consecutiveRecoveries > m.opts.MaxRecoveryAttempts {
			m.failBridge(br, fmt.Errorf("sandbox: exceeded max consecutive recovery attempts (%d): %s",
				m.opts.MaxRecoveryAttempts, reason))
			return
		}

		recovering = true
		lossReason = reason
		br.setState(StateNodeLost, reason, func(s *Status) {
			s.LastError = reason
		})

		delay := m.recoveryDelay(consecutiveRecoveries)
		timer := time.NewTimer(delay)
		select {
		case <-br.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (m *Manager) failBridge(br *tenantBridge, err error) {
	if br.ctx.Err() != nil {
		return
	}
	br.setState(StateFailed, err.Error(), func(s *Status) { s.LastError = err.Error() })
	m.failQueuedRequests(br, err)
}

func (m *Manager) cleanupStaleSandbox(br *tenantBridge, prev Status, lossReason string) error {
	inspectCtx, inspectCancel := context.WithTimeout(br.ctx, m.opts.ReadyTimeout)
	curSnap, inspectErr := m.opts.K8s.InspectSandbox(inspectCtx, br.tenantID)
	inspectCancel()

	sameDeadTarget := (prev.ContainerID != "" && curSnap.ContainerID == prev.ContainerID) ||
		(prev.PodName != "" && curSnap.PodName == prev.PodName) ||
		(prev.Endpoint != "" && curSnap.Endpoint == prev.Endpoint)
	if inspectErr != nil || !curSnap.Healthy || sameDeadTarget {
		delCtx, delCancel := context.WithTimeout(br.ctx, m.opts.ReadyTimeout)
		delErr := m.opts.K8s.deleteAndWaitGone(delCtx, br.tenantID, m.opts.PollInterval)
		delCancel()
		if delErr != nil {
			return delErr
		}
	}
	br.setState(StateRestoring, lossReason, func(s *Status) {
		s.LastError = lossReason
	})
	return nil
}

func (m *Manager) bootAndRestoreSandbox(br *tenantBridge, recovering bool, prev Status, nextGen uint64) (SandboxSnapshot, error) {
	var (
		restoreSpec *RestoreSpec
		finalize    func(context.Context, RestoreTarget)
	)
	if recovering && m.opts.Restorer != nil && !m.opts.K8s.warmPoolEnabled() {
		prepCtx, prepCancel := context.WithTimeout(br.ctx, m.opts.ReadyTimeout)
		spec, fin, prepErr := m.opts.Restorer.Prepare(prepCtx, br.tenantID, prev.NodeName, nextGen)
		prepCancel()
		if prepErr != nil {
			return SandboxSnapshot{}, prepErr
		}
		restoreSpec = spec
		finalize = fin
	}

	bootCtx, bootCancel := context.WithTimeout(br.ctx, m.opts.ReadyTimeout)
	endpoint, err := m.opts.K8s.waitReady(bootCtx, br.tenantID, m.opts.PollInterval, restoreSpec)
	bootCancel()
	if err != nil {
		return SandboxSnapshot{}, err
	}

	snapCtx, snapCancel := context.WithTimeout(br.ctx, m.opts.ReadyTimeout)
	snap, snapErr := m.opts.K8s.InspectSandbox(snapCtx, br.tenantID)
	if snapErr != nil {
		logs.Warn("sandbox: post-boot InspectSandbox failed",
			zap.String("tenant", br.tenantID), zap.Error(snapErr))
	}
	if snapErr != nil || snap.ContainerID == "" {
		cid, cidErr := m.opts.K8s.resolveContainerID(snapCtx, br.tenantID)
		if cidErr != nil {
			logs.Warn("sandbox: post-boot resolveContainerID failed",
				zap.String("tenant", br.tenantID), zap.Error(cidErr))
		} else {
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

	var postBoot func(context.Context, RestoreTarget) error
	switch {
	case restoreSpec != nil:
		if finalize != nil {
			postBoot = func(ctx context.Context, target RestoreTarget) error {
				finalize(ctx, target)
				return nil
			}
		}
	case recovering && m.opts.Restorer != nil:
		postBoot = m.opts.Restorer.Restore
	}
	if postBoot == nil {
		return snap, nil
	}
	if snap.ContainerID == "" {
		if snapErr != nil {
			return SandboxSnapshot{}, fmt.Errorf("sandbox: missing containerID for restore of tenant %q: %w", br.tenantID, snapErr)
		}
		return SandboxSnapshot{}, fmt.Errorf("sandbox: missing containerID for restore of tenant %q", br.tenantID)
	}

	restoreCtx, restoreCancel := context.WithTimeout(br.ctx, m.opts.ReadyTimeout)
	rErr := postBoot(restoreCtx, RestoreTarget{
		TenantID:    br.tenantID,
		SandboxName: snap.SandboxName,
		PodName:     snap.PodName,
		PodUID:      snap.PodUID,
		NodeName:    snap.NodeName,
		HostIP:      snap.HostIP,
		ContainerID: snap.ContainerID,
		Endpoint:    endpoint,
		Generation:  nextGen,
	})
	restoreCancel()
	if rErr != nil {
		return SandboxSnapshot{}, rErr
	}
	return snap, nil
}

func (m *Manager) dialAndWireBridge(br *tenantBridge, endpoint string) (*bus.Bus, func(), error) {
	var expectedClose atomic.Bool
	dialOpts := make([]bus.ClientOption, 0, len(m.opts.DialOptions)+1)
	dialOpts = append(dialOpts, m.opts.DialOptions...)
	dialOpts = append(dialOpts, bus.WithDisconnectHook(func(err error) {
		if expectedClose.Load() {
			return
		}
		br.triggerLoss("worker stream disconnected: " + err.Error())
	}))

	dialCtx, dialCancel := context.WithTimeout(br.ctx, m.opts.ReadyTimeout)
	remote, err := bus.DialTenant(dialCtx, endpoint, br.tenantID, dialOpts...)
	dialCancel()
	if err != nil {
		return nil, nil, err
	}

	var remoteUnsubs []func()
	cleanup := func() {
		expectedClose.Store(true)
		for _, u := range remoteUnsubs {
			u()
		}
		_ = remote.Close()
	}
	for _, pat := range inboundPatterns {
		subCtx, subCancel := context.WithTimeout(br.ctx, m.opts.ReadyTimeout)
		u, subErr := bus.Subscribe[json.RawMessage](subCtx, remote, pat, func(evCtx context.Context, e bus.Event[json.RawMessage]) error {
			_, pubErr := bus.PublishRaw(evCtx, br.local, e.Type, e.AgentID, e.Payload)
			if errors.Is(pubErr, bus.ErrClosed) {
				return nil
			}
			return pubErr
		})
		subCancel()
		if subErr != nil {
			cleanup()
			return nil, nil, fmt.Errorf("sandbox: subscribe remote %q: %w", pat, subErr)
		}
		remoteUnsubs = append(remoteUnsubs, u)
	}
	return remote, cleanup, nil
}

func (m *Manager) provisionAndConnect(br *tenantBridge, recovering bool, prev Status, lossReason string) (*bus.Bus, func(), bool) {
	if recovering {
		if err := m.cleanupStaleSandbox(br, prev, lossReason); err != nil {
			m.failBridge(br, err)
			return nil, nil, false
		}
	}
	nextGen := prev.Generation + 1
	snap, err := m.bootAndRestoreSandbox(br, recovering, prev, nextGen)
	if err != nil {
		m.failBridge(br, err)
		return nil, nil, false
	}
	remote, cleanup, err := m.dialAndWireBridge(br, snap.Endpoint)
	if err != nil {
		m.failBridge(br, err)
		return nil, nil, false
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
		s.Endpoint = snap.Endpoint
		s.Generation = nextGen
		if recovering {
			s.RecoveryCount++
		}
		s.LastError = ""
	})
	return remote, cleanup, true
}

func (m *Manager) flushOutbound(br *tenantBridge, remote *bus.Bus) (bool, string) {
	for {
		item, ok := br.pop()
		if !ok {
			return true, ""
		}
		pubCtx := telemetry.ExtractMap(bus.WithCorrelationID(br.ctx, item.correlationID), item.traceCtx)
		if _, err := bus.PublishRaw(pubCtx, remote, item.typ, item.agentID, item.payload); err != nil {
			if br.ctx.Err() != nil {
				return false, ""
			}
			if bus.IsNonRetryable(err) && !errors.Is(err, bus.ErrClosed) {
				logs.Error("sandbox: outbound publish rejected",
					zap.String("tenant", br.tenantID),
					zap.String("type", string(item.typ)),
					zap.Error(err))
				br.replyFrameError(item, http.StatusBadGateway, err.Error())
				continue
			}
			item.attempts++
			if item.attempts >= m.opts.MaxFrameRetries {
				logs.Error("sandbox: dropping outbound frame after repeated delivery failures",
					zap.String("tenant", br.tenantID),
					zap.String("type", string(item.typ)),
					zap.Int("attempts", item.attempts),
					zap.Error(err))
				br.replyFrameError(item, http.StatusServiceUnavailable, "sandbox outbound delivery failed: "+err.Error())
				continue
			}
			br.prepend(item)
			return false, "outbound publish failed: " + err.Error()
		}
	}
}

func (m *Manager) serveBridge(br *tenantBridge, remote *bus.Bus, cleanup func()) (bool, string) {
	defer cleanup()

	if ok, reason := m.flushOutbound(br, remote); !ok {
		return reason != "", reason
	}

	var healthC <-chan time.Time
	if m.opts.HealthInterval > 0 {
		ticker := time.NewTicker(m.opts.HealthInterval)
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
			if ok, reason := m.flushOutbound(br, remote); !ok {
				return reason != "", reason
			}
		case <-healthC:
			if reason, lost := m.detectSandboxLoss(br); lost {
				return true, reason
			}
		}
	}
}

func (m *Manager) detectSandboxLoss(br *tenantBridge) (string, bool) {
	cur := br.snapshot()
	checkCtx, cancel := context.WithTimeout(br.ctx, m.opts.ReadyTimeout)
	snap, err := m.opts.K8s.InspectSandbox(checkCtx, br.tenantID)
	cancel()
	if err != nil {
		if br.ctx.Err() == nil {
			logs.Warn("sandbox: health check InspectSandbox failed",
				zap.String("tenant", br.tenantID),
				zap.String("sandbox", cur.SandboxName),
				zap.Error(err))
		}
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

func (m *Manager) failQueuedRequests(br *tenantBridge, cause error) {
	if br.ctx.Err() == nil {
		logs.Error("sandbox: tenant sandbox bootstrap failed",
			zap.String("tenant", br.tenantID), zap.Error(cause))
	}
	for _, item := range br.drainAndClose() {
		br.replyFrameError(item, http.StatusServiceUnavailable, cause.Error())
	}
}
