package worker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/loop"
	"anyagent/pkg/pathutil"
	"anyagent/pkg/resource"
	"anyagent/pkg/tools"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

type session struct {
	loop   *loop.Loop
	slot   chan struct{}
	opts   loop.Options
	tenant string

	runMu       sync.Mutex
	activeRunID string
	cancelRun   context.CancelFunc

	routinesMu sync.Mutex
	closed     bool
	routines   []*routineEntry
}

func (s *Service) onSessionCreate(ctx context.Context, e bus.Event[webproto.SessionCreateRequest]) error {
	if s.isClosed() {
		return s.replyError(ctx, e.CorrelationID, http.StatusServiceUnavailable, bus.ErrClosed.Error())
	}
	req := e.Payload
	reqTenant := strings.TrimSpace(req.TenantID)
	if reqTenant != "" && reqTenant != s.tenantID {
		return s.replyError(ctx, e.CorrelationID, http.StatusForbidden, "tenant mismatch")
	}
	tenant := s.tenantID

	workspace, err := resolveWorkspace(s.workspaceRoot, req.Workspace)
	if err != nil {
		return s.replyError(ctx, e.CorrelationID, http.StatusBadRequest, err.Error())
	}

	opts := loop.Options{
		TenantID:     tenant,
		Adapter:      ai.AdapterID(req.Adapter),
		Model:        req.Model,
		APIKey:       req.APIKey,
		BaseURL:      req.BaseURL,
		Effort:       ai.Effort(req.Effort),
		Role:         req.Role,
		Style:        req.Style,
		Workspace:    workspace,
		MaxTurns:     req.MaxTurns,
		ApprovalMode: tools.ApprovalMode(req.ApprovalMode),
	}
	l, err := loop.New(s.bus, opts)
	if err != nil {
		return s.replyError(ctx, e.CorrelationID, http.StatusBadRequest, err.Error())
	}
	sess := &session{
		loop:   l,
		slot:   make(chan struct{}, 1),
		opts:   opts,
		tenant: tenant,
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		l.Close()
		return s.replyError(ctx, e.CorrelationID, http.StatusServiceUnavailable, bus.ErrClosed.Error())
	}
	s.sessions[l.ID()] = sess
	s.mu.Unlock()

	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, summaryOf(sess))
}

func resolveWorkspace(root, requested string) (string, error) {
	ws := strings.TrimSpace(requested)
	if root == "" {
		if ws == "" {
			return "", nil
		}
		absWS, err := filepath.Abs(ws)
		if err != nil {
			return "", fmt.Errorf("invalid workspace: %w", err)
		}
		if err := ensureDir(absWS); err != nil {
			return "", err
		}
		return absWS, nil
	}

	target := ws
	if target == "" {
		target = "."
	}
	realCandidate, err := pathutil.Contain(root, target)
	if err != nil {
		return "", fmt.Errorf("invalid workspace %q: %w", requested, err)
	}
	if err := ensureDir(realCandidate); err != nil {
		return "", err
	}

	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("invalid workspace root: %w", err)
	}
	realRoot, err := pathutil.Resolve(absRoot)
	if err != nil {
		return "", fmt.Errorf("invalid workspace root: %w", err)
	}
	finalWS, err := filepath.EvalSymlinks(realCandidate)
	if err != nil {
		return "", fmt.Errorf("resolve workspace: %w", err)
	}
	if !pathutil.IsWithin(realRoot, finalWS) {
		return "", fmt.Errorf("workspace %q escapes workspace root", requested)
	}
	return finalWS, nil
}

func ensureDir(dir string) error {
	if info, err := os.Stat(dir); err == nil {
		if !info.IsDir() {
			return fmt.Errorf("workspace path is not a directory: %s", dir)
		}
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat workspace: %w", err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create workspace: %w", err)
	}
	return nil
}

func (s *Service) onSessionList(ctx context.Context, e bus.Event[webproto.SessionListRequest]) error {
	if s.isClosed() {
		return s.replyError(ctx, e.CorrelationID, http.StatusServiceUnavailable, bus.ErrClosed.Error())
	}
	sessions := s.sessionSnapshot()
	out := make([]webproto.SessionSummary, 0, len(sessions))
	for _, sess := range sessions {
		out = append(out, summaryOf(sess))
	}
	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, out)
}

func (s *Service) onSessionGet(ctx context.Context, e bus.Event[webproto.SessionGetRequest]) error {
	sess, err := s.requireSession(ctx, e.CorrelationID, e.Payload.ID)
	if sess == nil {
		return err
	}
	createdAt, updatedAt, budget, auditLen := sess.loop.Context().Stat()
	rem := sess.loop.Executor().RememberedTools()
	if rem == nil {
		rem = map[string]bool{}
	}
	detail := webproto.SessionDetail{
		ID:               sess.loop.ID(),
		TenantID:         sess.tenant,
		Role:             sess.opts.Role,
		Adapter:          string(sess.opts.Adapter),
		Model:            sess.opts.Model,
		Workspace:        sess.opts.Workspace,
		MaxTurns:         sess.loop.MaxTurns(),
		ApprovalMode:     webproto.ApprovalMode(sess.loop.Executor().ApprovalMode()),
		Running:          sess.isRunning(),
		PendingApprovals: toProtoApprovals(sess.loop.Executor().PendingApprovals()),
		RememberedTools:  rem,
		Routines:         sess.listRoutines(),
		Budget:           webproto.TokenBudget(budget),
		CreatedAt:        createdAt,
		UpdatedAt:        updatedAt,
		EventCount:       auditLen,
	}
	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, detail)
}

func (s *Service) onSessionPatch(ctx context.Context, e bus.Event[webproto.SessionPatchRequest]) error {
	sess, err := s.requireSession(ctx, e.CorrelationID, e.Payload.ID)
	if sess == nil {
		return err
	}
	if e.Payload.ApprovalMode == nil || *e.Payload.ApprovalMode == "" {
		return s.replyError(ctx, e.CorrelationID, http.StatusBadRequest, "approvalMode must be non-empty")
	}
	if err := sess.loop.Executor().SetApprovalMode(tools.ApprovalMode(*e.Payload.ApprovalMode)); err != nil {
		return s.replyError(ctx, e.CorrelationID, http.StatusBadRequest, err.Error())
	}
	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, webproto.SessionPatchReply{
		ID:           sess.loop.ID(),
		ApprovalMode: webproto.ApprovalMode(sess.loop.Executor().ApprovalMode()),
	})
}

func (s *Service) onSessionDelete(ctx context.Context, e bus.Event[webproto.SessionDeleteRequest]) error {
	id := e.Payload.ID
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return s.replyError(ctx, e.CorrelationID, http.StatusServiceUnavailable, bus.ErrClosed.Error())
	}
	sess, ok := s.sessions[id]
	if !ok {
		s.mu.Unlock()
		return s.replyError(ctx, e.CorrelationID, http.StatusNotFound, "unknown agent "+id)
	}
	delete(s.sessions, id)
	remaining := len(s.sessions)
	s.mu.Unlock()

	sess.stopRoutines()
	sess.cancelActive("")
	sess.loop.Close()
	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, webproto.SessionDeleteReply{Remaining: remaining})
}

func (s *Service) onSessionHistory(ctx context.Context, e bus.Event[webproto.SessionHistoryRequest]) error {
	sess, err := s.requireSession(ctx, e.CorrelationID, e.Payload.ID)
	if sess == nil {
		return err
	}
	createdAt, _, _, _ := sess.loop.Context().Stat()
	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, webproto.SessionHistoryReply{
		CreatedAt: createdAt,
		Running:   sess.isRunning(),
		Messages:  projectHistory(sess.loop.History()),
	})
}

func (s *Service) onCapabilities(ctx context.Context, e bus.Event[webproto.CapabilitiesRequest]) error {
	if s.isClosed() {
		return s.replyError(ctx, e.CorrelationID, http.StatusServiceUnavailable, bus.ErrClosed.Error())
	}
	reqTenant := strings.TrimSpace(e.Payload.TenantID)
	if reqTenant != "" && reqTenant != s.tenantID {
		return s.replyError(ctx, e.CorrelationID, http.StatusForbidden, "tenant mismatch")
	}

	registered := tools.RegisteredForTenant(s.tenantID)
	toolList := make([]webproto.CapabilityTool, 0, len(registered))
	for _, rt := range registered {
		toolList = append(toolList, webproto.CapabilityTool{
			Name:        rt.Definition.Name,
			Description: rt.Definition.Description,
			Permission:  webproto.Permission(rt.Permission),
		})
	}

	adapters := ai.Adapters()
	adapterList := make([]webproto.CapabilityAdapter, 0, len(adapters))
	for _, a := range adapters {
		models := a.Models()
		mids := make([]string, 0, len(models))
		for _, m := range models {
			mids = append(mids, m.ID)
		}
		adapterList = append(adapterList, webproto.CapabilityAdapter{
			ID:      string(a.ID()),
			BaseURL: a.BaseURL(),
			Models:  mids,
		})
	}

	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, webproto.CapabilitiesReply{
		Tools:     toolList,
		Resources: resource.Types(),
		Adapters:  adapterList,
	})
}

func toProtoApprovals(src []tools.ApprovalRequest) []webproto.ApprovalRequest {
	out := make([]webproto.ApprovalRequest, len(src))
	for i, req := range src {
		out[i] = webproto.ApprovalRequest{
			CallID:     req.CallID,
			Name:       req.Name,
			Arguments:  req.Arguments,
			Permission: webproto.Permission(req.Permission),
			CreatedAt:  req.CreatedAt,
		}
	}
	return out
}
