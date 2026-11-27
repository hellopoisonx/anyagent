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

	"go.uber.org/zap"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
)

// Permission classifies a tool's side-effect tier for approval gating.
type Permission string

const (
	// PermRead covers side-effect-free inspection tools (read, glob, grep, expand_tool_result).
	PermRead Permission = "read"
	// PermWrite covers filesystem/resource mutation tools (write, edit).
	PermWrite Permission = "write"
	// PermExec covers arbitrary command execution and unclassified tools (bash, custom).
	PermExec Permission = "exec"
)

// Valid reports whether p is a recognized Permission tier.
func (p Permission) Valid() bool {
	return p == PermRead || p == PermWrite || p == PermExec
}

// Permissioner may be implemented by a Tool to declare its Permission tier.
// Tools that do not implement Permissioner default to PermExec.
type Permissioner interface {
	Permission() Permission
}

// ApprovalMode governs which tool calls execute automatically versus pause for
// explicit user approval.
type ApprovalMode string

const (
	// ApprovalYolo auto-approves all tools regardless of permission tier (default).
	ApprovalYolo ApprovalMode = "yolo"
	// ApprovalWrite auto-approves read-only and write tools; PermExec requires approval.
	ApprovalWrite ApprovalMode = "write"
	// ApprovalReadOnly auto-approves read-only tools; PermWrite and PermExec require approval.
	ApprovalReadOnly ApprovalMode = "read_only"
	// ApprovalAsk requires approval for every tool and remembers decisions when requested.
	ApprovalAsk ApprovalMode = "ask"
)

var (
	// ErrInvalidApprovalMode is returned when parsing an unknown ApprovalMode string.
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

// AutoApproves reports whether m automatically approves tools of tier p without prompting.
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
	// EventApprovalRequested is published when a tool call blocks awaiting user approval.
	EventApprovalRequested bus.Type = "tools.approval_requested"
	// EventApprovalResolved is published when a pending tool approval is approved or denied.
	EventApprovalResolved bus.Type = "tools.approval_resolved"
)

// ApprovalRequest describes one tool invocation waiting on user approval.
type ApprovalRequest struct {
	CallID     string     `json:"callID"`
	Name       string     `json:"name"`
	Arguments  string     `json:"arguments"`
	Permission Permission `json:"permission"`
	CreatedAt  time.Time  `json:"createdAt"`
}

// ApprovalDecision is the user's verdict for a pending ApprovalRequest.
type ApprovalDecision struct {
	Approved bool   `json:"approved"`
	Remember bool   `json:"remember,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// ApprovalResolution is the settled outcome of an ApprovalRequest.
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

// WithApprovalObserver attaches obs to ctx for Executor.Run.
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
	req ApprovalRequest
	ch  chan ApprovalDecision
}

// ApprovalMode returns the executor's active approval mode.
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
	var autoResolved []ApprovalResolution
	e.mu.Lock()
	e.mode = parsed
	for id, p := range e.pending {
		if parsed.AutoApproves(p.req.Permission) {
			delete(e.pending, id)
			p.ch <- ApprovalDecision{Approved: true}
			autoResolved = append(autoResolved, ApprovalResolution{
				CallID:   p.req.CallID,
				Name:     p.req.Name,
				Approved: true,
			})
		}
	}
	e.mu.Unlock()

	for _, res := range autoResolved {
		e.publishResolved(res)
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

// RememberedTools returns a copy of session-remembered per-tool approval decisions.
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
	e.publishResolved(res)
	p.ch <- dec
	return res, nil
}

// CancelApprovals denies and unblocks any pending approval requests (e.g. on session teardown).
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
		e.publishResolved(ApprovalResolution{
			CallID:   p.req.CallID,
			Name:     p.req.Name,
			Approved: false,
			Reason:   reason,
		})
		p.ch <- dec
	}
}

func (e *Executor) awaitApproval(ctx context.Context, call ai.ToolCall, perm Permission) error {
	e.mu.Lock()
	mode := e.mode
	if mode == "" {
		mode = ApprovalYolo
	}
	if mode.AutoApproves(perm) {
		e.mu.Unlock()
		return nil
	}
	if allowed, ok := e.remembered[call.Name]; ok {
		e.mu.Unlock()
		if allowed {
			return nil
		}
		return fmt.Errorf("tools: %s: execution denied by remembered policy", call.Name)
	}
	if err := ctx.Err(); err != nil {
		e.mu.Unlock()
		return err
	}
	callID := call.CallID
	if callID == "" {
		callID = newInvocationID()
	}
	if _, dup := e.pending[callID]; dup {
		e.mu.Unlock()
		return fmt.Errorf("tools: %s: duplicate pending approval %q", call.Name, callID)
	}
	req := ApprovalRequest{
		CallID:     callID,
		Name:       call.Name,
		Arguments:  call.Arguments,
		Permission: perm,
		CreatedAt:  time.Now().UTC(),
	}
	ch := make(chan ApprovalDecision, 1)
	e.pending[callID] = &pendingApproval{req: req, ch: ch}
	e.mu.Unlock()

	if _, err := bus.Publish(e.b, context.Background(), EventApprovalRequested, e.agentID, req); err != nil {
		logs.Error("tools: approval request event not published",
			zap.String("agent", e.agentID), zap.String("callID", callID), zap.Error(err))
	}
	obs := approvalObserverFrom(ctx)
	if obs.OnRequested != nil {
		obs.OnRequested(req)
	}

	select {
	case dec := <-ch:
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
			if dec.Reason != "" {
				return fmt.Errorf("tools: %s: execution denied: %s", call.Name, dec.Reason)
			}
			return fmt.Errorf("tools: %s: execution denied by user", call.Name)
		}
		return nil
	case <-ctx.Done():
		e.mu.Lock()
		_, unsettled := e.pending[callID]
		delete(e.pending, callID)
		e.mu.Unlock()
		if unsettled {
			// No resolver can reach the request anymore: close its lifecycle.
			e.publishResolved(ApprovalResolution{
				CallID: req.CallID, Name: req.Name, Approved: false, Reason: "caller context canceled",
			})
		}
		return ctx.Err()
	}
}

func (e *Executor) publishResolved(res ApprovalResolution) {
	if _, err := bus.Publish(e.b, context.Background(), EventApprovalResolved, e.agentID, res); err != nil {
		logs.Error("tools: approval resolved event not published",
			zap.String("agent", e.agentID), zap.String("callID", res.CallID), zap.Error(err))
	}
}
