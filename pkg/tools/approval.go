package tools

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
)

type Permission string

const (
	PermRead  Permission = "read"
	PermWrite Permission = "write"
	PermExec  Permission = "exec"
)

func (p Permission) Valid() bool {
	return p == PermRead || p == PermWrite || p == PermExec
}

// Permissioner may be implemented by a Tool to declare its Permission tier.
// Tools that do not implement Permissioner default to PermExec.
type Permissioner interface {
	Permission() Permission
}

type ApprovalMode string

const (
	ApprovalYolo     ApprovalMode = "yolo"
	ApprovalWrite    ApprovalMode = "write"
	ApprovalReadOnly ApprovalMode = "read_only"
	ApprovalAsk      ApprovalMode = "ask"
)

var (
	ErrInvalidApprovalMode = errors.New("tools: invalid approval mode")
	// ErrApprovalNotFound is returned when resolving an unknown or already-settled callID.
	ErrApprovalNotFound = errors.New("tools: pending approval not found")
)

// ParseApprovalMode normalizes and validates raw into a canonical ApprovalMode.
// An empty string defaults to ApprovalYolo.
func ParseApprovalMode(raw string) (ApprovalMode, error) {
	switch strings.TrimSpace(raw) {
	case "", string(ApprovalYolo):
		return ApprovalYolo, nil
	case string(ApprovalWrite):
		return ApprovalWrite, nil
	case string(ApprovalReadOnly), "read only", "read-only", "readonly":
		return ApprovalReadOnly, nil
	case string(ApprovalAsk):
		return ApprovalAsk, nil
	default:
		return "", fmt.Errorf("%w: %q (want yolo, write, read_only, or ask)", ErrInvalidApprovalMode, raw)
	}
}

func (m ApprovalMode) AutoApproves(p Permission) bool {
	switch m {
	case "", ApprovalYolo:
		return true
	case ApprovalWrite:
		return p == PermRead || p == PermWrite
	case ApprovalReadOnly:
		return p == PermRead
	case ApprovalAsk:
		return false
	default:
		return false
	}
}

const (
	EventApprovalRequested bus.Type = "tools.approval_requested"
	EventApprovalResolved  bus.Type = "tools.approval_resolved"
)

type ApprovalRequest struct {
	CallID     string     `json:"callID"`
	Name       string     `json:"name"`
	Arguments  string     `json:"arguments"`
	Permission Permission `json:"permission"`
	CreatedAt  time.Time  `json:"createdAt"`
}

type ApprovalDecision struct {
	Approved bool   `json:"approved"`
	Remember bool   `json:"remember,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

type ApprovalResolution struct {
	CallID   string `json:"callID"`
	Name     string `json:"name"`
	Approved bool   `json:"approved"`
	Remember bool   `json:"remember,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// ApprovalObserver receives synchronous lifecycle callbacks on the caller's
// goroutine around an approval wait (used by loop.Run to emit ordered SSE events).
type ApprovalObserver struct {
	OnRequested func(ApprovalRequest)
	OnResolved  func(ApprovalResolution)
}

type approvalObserverKey struct{}

func WithApprovalObserver(ctx context.Context, obs ApprovalObserver) context.Context {
	return context.WithValue(ctx, approvalObserverKey{}, obs)
}

func approvalObserverFrom(ctx context.Context) ApprovalObserver {
	if ctx == nil {
		return ApprovalObserver{}
	}
	obs, _ := ctx.Value(approvalObserverKey{}).(ApprovalObserver)
	return obs
}

type pendingApproval struct {
	req           ApprovalRequest
	ch            chan ApprovalDecision
	correlationID string
}

func (e *Executor) ApprovalMode() ApprovalMode {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.mode == "" {
		return ApprovalYolo
	}
	return e.mode
}

// SetApprovalMode updates the executor's approval mode. Any currently pending
// requests that the new mode auto-approves are released immediately.
func (e *Executor) SetApprovalMode(mode ApprovalMode) error {
	parsed, err := ParseApprovalMode(string(mode))
	if err != nil {
		return err
	}
	type correlatedResolution struct {
		correlationID string
		res           ApprovalResolution
	}
	var autoResolved []correlatedResolution
	e.mu.Lock()
	prev := e.mode
	e.mode = parsed
	for id, p := range e.pending {
		if parsed.AutoApproves(p.req.Permission) {
			delete(e.pending, id)
			p.ch <- ApprovalDecision{Approved: true}
			autoResolved = append(autoResolved, correlatedResolution{correlationID: p.correlationID, res: ApprovalResolution{
				CallID:   p.req.CallID,
				Name:     p.req.Name,
				Approved: true,
			}})
		}
	}
	e.mu.Unlock()

	if prev != parsed || len(autoResolved) > 0 {
		logs.Info("tools: approval mode updated",
			zap.String("tenant", e.tenantID),
			zap.String("agent_id", e.agentID),
			zap.String("from", string(prev)),
			zap.String("to", string(parsed)),
			zap.Int("auto_released", len(autoResolved)),
		)
	}
	for _, item := range autoResolved {
		e.publishResolved(item.correlationID, item.res)
	}
	return nil
}

// PendingApprovals returns a deterministic snapshot of all unsettled approval requests.
func (e *Executor) PendingApprovals() []ApprovalRequest {
	e.mu.Lock()
	out := make([]ApprovalRequest, 0, len(e.pending))
	for _, p := range e.pending {
		out = append(out, p.req)
	}
	e.mu.Unlock()
	slices.SortFunc(out, func(a, b ApprovalRequest) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.CallID, b.CallID)
	})
	return out
}

func (e *Executor) RememberedTools() map[string]bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.remembered) == 0 {
		return map[string]bool{}
	}
	return maps.Clone(e.remembered)
}

// ResolveApproval settles the pending approval identified by callID. When
// dec.Remember is true, the decision is recorded for future calls to the same
// tool name within this executor's session.
func (e *Executor) ResolveApproval(callID string, dec ApprovalDecision) (ApprovalResolution, error) {
	e.mu.Lock()
	p, ok := e.pending[callID]
	if !ok {
		e.mu.Unlock()
		return ApprovalResolution{}, fmt.Errorf("%w: %q", ErrApprovalNotFound, callID)
	}
	delete(e.pending, callID)
	if dec.Remember {
		if e.remembered == nil {
			e.remembered = map[string]bool{}
		}
		e.remembered[p.req.Name] = dec.Approved
	}
	e.mu.Unlock()

	res := ApprovalResolution{
		CallID:   p.req.CallID,
		Name:     p.req.Name,
		Approved: dec.Approved,
		Remember: dec.Remember,
		Reason:   dec.Reason,
	}
	e.publishResolved(p.correlationID, res)
	p.ch <- dec
	return res, nil
}

func (e *Executor) CancelApprovals(reason string) {
	e.mu.Lock()
	if len(e.pending) == 0 {
		e.mu.Unlock()
		return
	}
	drained := make([]*pendingApproval, 0, len(e.pending))
	for id, p := range e.pending {
		delete(e.pending, id)
		drained = append(drained, p)
	}
	e.mu.Unlock()

	for _, p := range drained {
		dec := ApprovalDecision{Approved: false, Reason: reason}
		e.publishResolved(p.correlationID, ApprovalResolution{
			CallID:   p.req.CallID,
			Name:     p.req.Name,
			Approved: false,
			Reason:   reason,
		})
		p.ch <- dec
	}
}

type approvalStart uint8

const (
	approvalStartPending approvalStart = iota
	approvalStartAutoMode
	approvalStartRememberedAllow
)

func (e *Executor) beginApproval(ctx context.Context, call ai.ToolCall, perm Permission) (approvalStart, ApprovalMode, *pendingApproval, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	mode := e.mode
	if mode == "" {
		mode = ApprovalYolo
	}
	if mode.AutoApproves(perm) {
		return approvalStartAutoMode, mode, nil, nil
	}
	if allowed, ok := e.remembered[call.Name]; ok {
		if allowed {
			return approvalStartRememberedAllow, mode, nil, nil
		}
		return 0, mode, nil, fmt.Errorf("tools: %s: execution denied by remembered policy", call.Name)
	}
	if err := ctx.Err(); err != nil {
		return 0, mode, nil, err
	}
	callID := call.CallID
	if callID == "" {
		callID = newInvocationID()
	}
	if _, dup := e.pending[callID]; dup {
		return 0, mode, nil, fmt.Errorf("tools: %s: duplicate pending approval %q", call.Name, callID)
	}
	p := &pendingApproval{
		req: ApprovalRequest{
			CallID:     callID,
			Name:       call.Name,
			Arguments:  call.Arguments,
			Permission: perm,
			CreatedAt:  time.Now().UTC(),
		},
		ch:            make(chan ApprovalDecision, 1),
		correlationID: bus.CorrelationIDFrom(ctx),
	}
	e.pending[callID] = p
	return approvalStartPending, mode, p, nil
}

func (e *Executor) awaitApproval(ctx context.Context, call ai.ToolCall, perm Permission) error {
	start, mode, p, err := e.beginApproval(ctx, call, perm)
	if err != nil {
		return err
	}
	switch start {
	case approvalStartAutoMode:
		if perm != PermRead {
			trace.SpanFromContext(ctx).SetAttributes(
				attribute.String("anyagent.tool.approval_mode", string(mode)),
				attribute.String("anyagent.tool.permission", string(perm)),
				attribute.Bool("anyagent.tool.auto_approved", true),
			)
			logs.Info("tools: auto-approved",
				logs.TraceField(ctx),
				zap.String("tenant", e.tenantID),
				zap.String("agent_id", e.agentID),
				zap.String("tool", call.Name),
				zap.String("call_id", call.CallID),
				zap.String("permission", string(perm)),
				zap.String("mode", string(mode)),
			)
		}
		return nil
	case approvalStartRememberedAllow:
		trace.SpanFromContext(ctx).SetAttributes(
			attribute.String("anyagent.tool.approval_mode", string(mode)),
			attribute.String("anyagent.tool.permission", string(perm)),
			attribute.Bool("anyagent.tool.auto_approved", true),
			attribute.Bool("anyagent.tool.remembered", true),
		)
		logs.Info("tools: auto-approved via remembered rule",
			logs.TraceField(ctx),
			zap.String("tenant", e.tenantID),
			zap.String("agent_id", e.agentID),
			zap.String("tool", call.Name),
			zap.String("call_id", call.CallID),
			zap.String("permission", string(perm)),
		)
		return nil
	}

	req := p.req
	ctx, span := otel.Tracer("anyagent/tools").Start(ctx, "tool.approval",
		trace.WithAttributes(
			attribute.String("gen_ai.tool.name", call.Name),
			attribute.String("gen_ai.tool.call.id", req.CallID),
			attribute.String("anyagent.tool.permission", string(perm)),
			attribute.String("anyagent.agent_id", e.agentID),
		),
	)
	defer span.End()

	if _, err := bus.Publish(ctx, e.b, EventApprovalRequested, e.agentID, req); err != nil {
		logs.Error("tools: approval request event not published",
			logs.TraceField(ctx), zap.String("agent_id", e.agentID), zap.String("call_id", req.CallID), zap.Error(err))
	}
	obs := approvalObserverFrom(ctx)
	if obs.OnRequested != nil {
		obs.OnRequested(req)
	}

	select {
	case dec := <-p.ch:
		span.SetAttributes(
			attribute.Bool("anyagent.approval.approved", dec.Approved),
			attribute.Bool("anyagent.approval.remember", dec.Remember),
		)
		if dec.Reason != "" {
			span.SetAttributes(attribute.String("anyagent.approval.reason", dec.Reason))
		}
		if obs.OnResolved != nil {
			obs.OnResolved(ApprovalResolution{
				CallID:   req.CallID,
				Name:     req.Name,
				Approved: dec.Approved,
				Remember: dec.Remember,
				Reason:   dec.Reason,
			})
		}
		if !dec.Approved {
			err := fmt.Errorf("tools: %s: execution denied by user", call.Name)
			if dec.Reason != "" {
				err = fmt.Errorf("tools: %s: execution denied: %s", call.Name, dec.Reason)
			}
			span.SetStatus(codes.Error, err.Error())
			return err
		}
		return nil
	case <-ctx.Done():
		e.mu.Lock()
		_, unsettled := e.pending[req.CallID]
		delete(e.pending, req.CallID)
		e.mu.Unlock()
		var res ApprovalResolution
		if unsettled {
			res = ApprovalResolution{
				CallID: req.CallID, Name: req.Name, Approved: false, Reason: "caller context canceled",
			}
			e.publishResolved(bus.CorrelationIDFrom(ctx), res)
		} else {
			dec := <-p.ch
			res = ApprovalResolution{
				CallID:   req.CallID,
				Name:     req.Name,
				Approved: dec.Approved,
				Remember: dec.Remember,
				Reason:   dec.Reason,
			}
		}
		if obs.OnResolved != nil {
			obs.OnResolved(res)
		}
		span.RecordError(ctx.Err())
		span.SetStatus(codes.Error, ctx.Err().Error())
		return ctx.Err()
	}
}

func (e *Executor) publishResolved(correlationID string, res ApprovalResolution) {
	ctx := bus.WithCorrelationID(context.Background(), correlationID)
	if _, err := bus.Publish(ctx, e.b, EventApprovalResolved, e.agentID, res); err != nil {
		logs.Error("tools: approval resolved event not published",
			logs.TraceField(ctx), zap.String("agent_id", e.agentID), zap.String("call_id", res.CallID), zap.Error(err))
	}
}
