// Package worker hosts per-tenant agent sessions (loop.Loop, ctxmgr.Track,
// tools.Executor) behind the event bus so HTTP gateways (pkg/web) remain
// completely decoupled from session and sandbox execution.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/loop"
	"anyagent/pkg/tools"
)

type session struct {
	loop   *loop.Loop
	slot   chan struct{}
	opts   loop.Options
	tenant string

	runMu       sync.Mutex
	activeRunID string
	cancelRun   context.CancelFunc
}

func (s *session) setRun(runID string, cancel context.CancelFunc) {
	s.runMu.Lock()
	s.activeRunID = runID
	s.cancelRun = cancel
	s.runMu.Unlock()
}

func (s *session) clearRun(runID string) {
	s.runMu.Lock()
	if s.activeRunID == runID {
		s.activeRunID = ""
		s.cancelRun = nil
	}
	s.runMu.Unlock()
}

func (s *session) cancelActive(runID string) {
	s.runMu.Lock()
	var fn context.CancelFunc
	if runID == "" || s.activeRunID == runID {
		fn = s.cancelRun
	}
	s.runMu.Unlock()
	if fn != nil {
		fn()
	}
}

// Service manages agent sessions for one tenant Bus.
type Service struct {
	tenantID string
	bus      *bus.Bus

	mu       sync.Mutex
	sessions map[string]*session
	unsubs   []func()
}

// AttachManager attaches a worker Service to every tenant Bus created on mgr.
func AttachManager(mgr *bus.Manager) {
	mgr.OnTenant(func(tenantID string, b *bus.Bus) {
		AttachTenant(tenantID, b)
	})
}

// AttachTenant binds a new worker Service to b for tenantID.
func AttachTenant(tenantID string, b *bus.Bus) *Service {
	if b == nil || tenantID == "" {
		panic("worker: AttachTenant: non-empty tenantID and non-nil bus required")
	}
	s := &Service{
		tenantID: tenantID,
		bus:      b,
		sessions: make(map[string]*session),
	}
	s.unsubs = []func(){
		bus.Subscribe(b, string(bus.EventSessionCreate), s.onSessionCreate),
		bus.Subscribe(b, string(bus.EventSessionList), s.onSessionList),
		bus.Subscribe(b, string(bus.EventSessionGet), s.onSessionGet),
		bus.Subscribe(b, string(bus.EventSessionPatch), s.onSessionPatch),
		bus.Subscribe(b, string(bus.EventSessionDelete), s.onSessionDelete),
		bus.Subscribe(b, string(bus.EventRunStart), s.onRunStart),
		bus.Subscribe(b, string(bus.EventRunCancel), s.onRunCancel),
		bus.Subscribe(b, string(bus.EventApprovalList), s.onApprovalList),
		bus.Subscribe(b, string(bus.EventApprovalResolve), s.onApprovalResolve),
	}
	b.OnClose(s.Close)
	return s
}

// Close cancels all active runs and unsettled approvals for this tenant.
func (s *Service) Close() {
	s.mu.Lock()
	sessions := make([]*session, 0, len(s.sessions))
	for _, sess := range s.sessions {
		sessions = append(sessions, sess)
	}
	s.sessions = make(map[string]*session)
	unsubs := s.unsubs
	s.unsubs = nil
	s.mu.Unlock()

	for _, u := range unsubs {
		u()
	}
	for _, sess := range sessions {
		sess.cancelActive("")
		sess.loop.CancelApprovals("tenant worker closed")
	}
}

func (s *Service) sessionByID(id string) (*session, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[id]
	return sess, ok
}

func (s *Service) onSessionCreate(_ context.Context, e bus.Event[bus.SessionCreateRequest]) error {
	req := e.Payload
	tenant := req.TenantID
	if tenant == "" {
		tenant = s.tenantID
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
		Workspace:    req.Workspace,
		MaxTurns:     req.MaxTurns,
		ApprovalMode: tools.ApprovalMode(req.ApprovalMode),
	}
	l, err := loop.New(s.bus, opts)
	if err != nil {
		return bus.Reply(s.bus, e.TraceID, http.StatusBadRequest, bus.SessionSummary{}, err.Error())
	}
	sess := &session{
		loop:   l,
		slot:   make(chan struct{}, 1),
		opts:   opts,
		tenant: tenant,
	}
	s.mu.Lock()
	s.sessions[l.ID()] = sess
	s.mu.Unlock()

	return bus.Reply(s.bus, e.TraceID, http.StatusCreated, summaryOf(sess), "")
}

func (s *Service) onSessionList(_ context.Context, e bus.Event[bus.SessionListRequest]) error {
	s.mu.Lock()
	out := make([]bus.SessionSummary, 0, len(s.sessions))
	for _, sess := range s.sessions {
		out = append(out, summaryOf(sess))
	}
	s.mu.Unlock()
	return bus.Reply(s.bus, e.TraceID, http.StatusOK, out, "")
}

func (s *Service) onSessionGet(_ context.Context, e bus.Event[bus.SessionGetRequest]) error {
	sess, ok := s.sessionByID(e.Payload.ID)
	if !ok {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, bus.SessionDetail{}, "unknown agent "+e.Payload.ID)
	}
	agCtx := sess.loop.Context()
	var snap struct {
		CreatedAt time.Time       `json:"createdAt"`
		UpdatedAt time.Time       `json:"updatedAt"`
		Budget    json.RawMessage `json:"budget"`
	}
	if raw, err := agCtx.Snapshot(); err == nil {
		_ = json.Unmarshal(raw, &snap)
	}
	if len(snap.Budget) == 0 {
		snap.Budget, _ = json.Marshal(agCtx.Budget)
		snap.CreatedAt = agCtx.CreatedAt
		snap.UpdatedAt = agCtx.UpdatedAt
	}
	rem := sess.loop.RememberedTools()
	if rem == nil {
		rem = map[string]bool{}
	}
	detail := bus.SessionDetail{
		ID:               sess.loop.ID(),
		TenantID:         sess.tenant,
		Adapter:          string(sess.opts.Adapter),
		Model:            sess.opts.Model,
		MaxTurns:         sess.loop.MaxTurns(),
		ApprovalMode:     string(sess.loop.ApprovalMode()),
		PendingApprovals: convertApprovals(sess.loop.PendingApprovals()),
		RememberedTools:  rem,
		Budget:           snap.Budget,
		CreatedAt:        snap.CreatedAt,
		UpdatedAt:        snap.UpdatedAt,
		AuditEntries:     len(agCtx.Audit()),
	}
	return bus.Reply(s.bus, e.TraceID, http.StatusOK, detail, "")
}

func (s *Service) onSessionPatch(_ context.Context, e bus.Event[bus.SessionPatchRequest]) error {
	sess, ok := s.sessionByID(e.Payload.ID)
	if !ok {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, bus.SessionPatchReply{}, "unknown agent "+e.Payload.ID)
	}
	if e.Payload.ApprovalMode == nil || *e.Payload.ApprovalMode == "" {
		return bus.Reply(s.bus, e.TraceID, http.StatusBadRequest, bus.SessionPatchReply{}, "approvalMode must be non-empty")
	}
	if err := sess.loop.SetApprovalMode(tools.ApprovalMode(*e.Payload.ApprovalMode)); err != nil {
		return bus.Reply(s.bus, e.TraceID, http.StatusBadRequest, bus.SessionPatchReply{}, err.Error())
	}
	return bus.Reply(s.bus, e.TraceID, http.StatusOK, bus.SessionPatchReply{
		ID:           sess.loop.ID(),
		ApprovalMode: string(sess.loop.ApprovalMode()),
	}, "")
}

func (s *Service) onSessionDelete(_ context.Context, e bus.Event[bus.SessionDeleteRequest]) error {
	id := e.Payload.ID
	s.mu.Lock()
	sess, ok := s.sessions[id]
	if !ok {
		s.mu.Unlock()
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, bus.SessionDeleteReply{}, "unknown agent "+id)
	}
	delete(s.sessions, id)
	remaining := len(s.sessions)
	s.mu.Unlock()

	sess.cancelActive("")
	sess.loop.CancelApprovals("agent session deleted")
	return bus.Reply(s.bus, e.TraceID, http.StatusOK, bus.SessionDeleteReply{Remaining: remaining}, "")
}

func (s *Service) onRunStart(_ context.Context, e bus.Event[bus.RunStartRequest]) error {
	sess, ok := s.sessionByID(e.Payload.ID)
	if !ok {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, bus.RunStartReply{}, "unknown agent "+e.Payload.ID)
	}
	if e.Payload.Input == "" {
		return bus.Reply(s.bus, e.TraceID, http.StatusBadRequest, bus.RunStartReply{}, "input must be non-empty")
	}
	select {
	case sess.slot <- struct{}{}:
	default:
		return bus.Reply(s.bus, e.TraceID, http.StatusConflict, bus.RunStartReply{}, "agent is running a cycle")
	}

	runID := e.TraceID
	runCtx, cancel := context.WithCancel(context.Background())
	sess.setRun(runID, cancel)

	if err := bus.Reply(s.bus, runID, http.StatusOK, bus.RunStartReply{RunID: runID}, ""); err != nil {
		sess.clearRun(runID)
		cancel()
		<-sess.slot
		return err
	}

	go s.executeRun(sess, runCtx, cancel, runID, e.Payload.Input)
	return nil
}

func (s *Service) executeRun(sess *session, runCtx context.Context, cancel context.CancelFunc, runID, input string) {
	defer func() {
		cancel()
		sess.clearRun(runID)
		<-sess.slot
	}()

	queue := bus.StreamQueue(sess.loop.ID())
	traceCtx := bus.WithTrace(context.Background(), runID)

	emit := func(ev loop.Event) {
		raw, err := json.Marshal(ev)
		if err != nil {
			return
		}
		_, _ = bus.Publish(s.bus, traceCtx, bus.EventRunFrame, queue, bus.RunFrame{Data: raw})
	}

	if err := sess.loop.Run(runCtx, input, emit); err != nil {
		raw, _ := json.Marshal(map[string]string{"type": "error", "output": err.Error()})
		_, _ = bus.Publish(s.bus, traceCtx, bus.EventRunFrame, queue, bus.RunFrame{Data: raw})
	}
	_, _ = bus.Publish(s.bus, traceCtx, bus.EventRunFrame, queue, bus.RunFrame{EOF: true})
}

func (s *Service) onRunCancel(_ context.Context, e bus.Event[bus.RunCancelRequest]) error {
	if sess, ok := s.sessionByID(e.Payload.ID); ok {
		sess.cancelActive(e.Payload.RunID)
	}
	return nil
}

func (s *Service) onApprovalList(_ context.Context, e bus.Event[bus.ApprovalListRequest]) error {
	sess, ok := s.sessionByID(e.Payload.ID)
	if !ok {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, []bus.ApprovalPending(nil), "unknown agent "+e.Payload.ID)
	}
	return bus.Reply(s.bus, e.TraceID, http.StatusOK, convertApprovals(sess.loop.PendingApprovals()), "")
}

func (s *Service) onApprovalResolve(_ context.Context, e bus.Event[bus.ApprovalResolveRequest]) error {
	sess, ok := s.sessionByID(e.Payload.ID)
	if !ok {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, bus.ApprovalVerdict{}, "unknown agent "+e.Payload.ID)
	}
	if e.Payload.Approved == nil {
		return bus.Reply(s.bus, e.TraceID, http.StatusBadRequest, bus.ApprovalVerdict{}, "approved is required")
	}
	res, err := sess.loop.ResolveApproval(e.Payload.CallID, tools.ApprovalDecision{
		Approved: *e.Payload.Approved,
		Remember: e.Payload.Remember,
		Reason:   e.Payload.Reason,
	})
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, tools.ErrApprovalNotFound) {
			status = http.StatusNotFound
		}
		return bus.Reply(s.bus, e.TraceID, status, bus.ApprovalVerdict{}, err.Error())
	}
	return bus.Reply(s.bus, e.TraceID, http.StatusOK, bus.ApprovalVerdict{
		CallID:   res.CallID,
		Name:     res.Name,
		Approved: res.Approved,
		Remember: res.Remember,
		Reason:   res.Reason,
	}, "")
}

func summaryOf(sess *session) bus.SessionSummary {
	return bus.SessionSummary{
		ID:           sess.loop.ID(),
		TenantID:     sess.tenant,
		Adapter:      string(sess.opts.Adapter),
		Model:        sess.opts.Model,
		ApprovalMode: string(sess.loop.ApprovalMode()),
	}
}

func convertApprovals(in []tools.ApprovalRequest) []bus.ApprovalPending {
	out := make([]bus.ApprovalPending, 0, len(in))
	for _, r := range in {
		out = append(out, bus.ApprovalPending{
			CallID:     r.CallID,
			Name:       r.Name,
			Arguments:  r.Arguments,
			Permission: string(r.Permission),
			CreatedAt:  r.CreatedAt,
		})
	}
	return out
}
