// Package worker hosts per-tenant agent sessions (loop.Loop, ctxmgr.Track,
// tools.Executor) behind the event bus so HTTP gateways (pkg/web) remain
// completely decoupled from session and sandbox execution.
package worker

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/loop"
	"anyagent/pkg/resource"
	"anyagent/pkg/tools"
)

type routineEntry struct {
	data   bus.Routine
	stopCh chan struct{}
	once   sync.Once
}

func (r *routineEntry) stop() {
	if r.stopCh != nil {
		r.once.Do(func() { close(r.stopCh) })
	}
}

type session struct {
	loop   *loop.Loop
	slot   chan struct{}
	opts   loop.Options
	tenant string

	runMu       sync.Mutex
	activeRunID string
	cancelRun   context.CancelFunc

	routinesMu sync.Mutex
	routines   []*routineEntry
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

func (s *session) isRunning() bool {
	s.runMu.Lock()
	active := s.activeRunID != ""
	s.runMu.Unlock()
	return active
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

func (s *session) listRoutines() []bus.Routine {
	s.routinesMu.Lock()
	defer s.routinesMu.Unlock()
	out := make([]bus.Routine, 0, len(s.routines))
	for _, r := range s.routines {
		out = append(out, r.data)
	}
	return out
}

func (s *session) findRoutine(id string) (*routineEntry, bool) {
	s.routinesMu.Lock()
	defer s.routinesMu.Unlock()
	for _, r := range s.routines {
		if r.data.ID == id {
			return r, true
		}
	}
	return nil, false
}

func (s *session) recordRoutineRun(id string, err error) {
	s.routinesMu.Lock()
	defer s.routinesMu.Unlock()
	for _, r := range s.routines {
		if r.data.ID == id {
			r.data.LastRunAt = time.Now().UTC()
			if err != nil {
				r.data.LastError = err.Error()
			} else {
				r.data.LastError = ""
			}
			return
		}
	}
}

func (s *session) deleteRoutine(id string) bool {
	s.routinesMu.Lock()
	for i, r := range s.routines {
		if r.data.ID == id {
			s.routines = append(s.routines[:i], s.routines[i+1:]...)
			s.routinesMu.Unlock()
			r.stop()
			return true
		}
	}
	s.routinesMu.Unlock()
	return false
}

func (s *session) stopRoutines() {
	s.routinesMu.Lock()
	items := s.routines
	s.routines = nil
	s.routinesMu.Unlock()
	for _, r := range items {
		r.stop()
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
		bus.Subscribe(b, string(bus.EventSessionHistory), s.onSessionHistory),
		bus.Subscribe(b, string(bus.EventCapabilities), s.onCapabilities),
		bus.Subscribe(b, string(bus.EventRoutineList), s.onRoutineList),
		bus.Subscribe(b, string(bus.EventRoutineCreate), s.onRoutineCreate),
		bus.Subscribe(b, string(bus.EventRoutineDelete), s.onRoutineDelete),
		bus.Subscribe(b, string(bus.EventRoutineRun), s.onRoutineRun),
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
		sess.stopRoutines()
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
	workspace := strings.TrimSpace(req.Workspace)
	if workspace != "" {
		absWS, err := filepath.Abs(workspace)
		if err != nil {
			return bus.Reply(s.bus, e.TraceID, http.StatusBadRequest, bus.SessionSummary{}, "invalid workspace: "+err.Error())
		}
		if info, err := os.Stat(absWS); err == nil {
			if !info.IsDir() {
				return bus.Reply(s.bus, e.TraceID, http.StatusBadRequest, bus.SessionSummary{}, "workspace path is not a directory: "+absWS)
			}
		} else if errors.Is(err, os.ErrNotExist) {
			if err := os.MkdirAll(absWS, 0o755); err != nil {
				return bus.Reply(s.bus, e.TraceID, http.StatusBadRequest, bus.SessionSummary{}, "create workspace: "+err.Error())
			}
		} else {
			return bus.Reply(s.bus, e.TraceID, http.StatusBadRequest, bus.SessionSummary{}, "stat workspace: "+err.Error())
		}
		workspace = absWS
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
		Role:             sess.opts.Role,
		Adapter:          string(sess.opts.Adapter),
		Model:            sess.opts.Model,
		Workspace:        sess.opts.Workspace,
		MaxTurns:         sess.loop.MaxTurns(),
		ApprovalMode:     string(sess.loop.ApprovalMode()),
		Running:          sess.isRunning(),
		PendingApprovals: convertApprovals(sess.loop.PendingApprovals()),
		RememberedTools:  rem,
		Routines:         sess.listRoutines(),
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

	sess.stopRoutines()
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

	go s.executeRun(sess, runCtx, cancel, runID, e.Payload.Input, true, nil)
	return nil
}

func (s *Service) executeRun(sess *session, runCtx context.Context, cancel context.CancelFunc, runID, input string, stream bool, onFinish func(error)) {
	var runErr error
	defer func() {
		cancel()
		sess.clearRun(runID)
		<-sess.slot
		if onFinish != nil {
			onFinish(runErr)
		}
	}()

	var emit func(loop.Event)
	queue := bus.StreamQueue(sess.loop.ID())
	traceCtx := bus.WithTrace(context.Background(), runID)
	if stream {
		emit = func(ev loop.Event) {
			raw, err := json.Marshal(ev)
			if err != nil {
				return
			}
			_, _ = bus.Publish(s.bus, traceCtx, bus.EventRunFrame, queue, bus.RunFrame{Data: raw})
		}
	}

	if err := sess.loop.Run(runCtx, input, emit); err != nil {
		runErr = err
		if stream {
			raw, _ := json.Marshal(map[string]string{"type": "error", "output": err.Error()})
			_, _ = bus.Publish(s.bus, traceCtx, bus.EventRunFrame, queue, bus.RunFrame{Data: raw})
		}
	}
	if stream {
		_, _ = bus.Publish(s.bus, traceCtx, bus.EventRunFrame, queue, bus.RunFrame{EOF: true})
	}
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

func (s *Service) onSessionHistory(_ context.Context, e bus.Event[bus.SessionHistoryRequest]) error {
	sess, ok := s.sessionByID(e.Payload.ID)
	if !ok {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, bus.SessionHistoryReply{}, "unknown agent "+e.Payload.ID)
	}
	createdAt, _ := sessionTimes(sess)
	return bus.Reply(s.bus, e.TraceID, http.StatusOK, bus.SessionHistoryReply{
		CreatedAt: createdAt,
		Running:   sess.isRunning(),
		Messages:  projectHistory(sess.loop.History()),
	}, "")
}

func (s *Service) onCapabilities(_ context.Context, e bus.Event[bus.CapabilitiesRequest]) error {
	tenant := strings.TrimSpace(e.Payload.TenantID)
	if tenant == "" {
		tenant = s.tenantID
	}
	names := tools.NamesForTenant(tenant)
	toolList := make([]bus.CapabilityTool, 0, len(names))
	for _, name := range names {
		def, _ := tools.DefinitionForTenant(tenant, name)
		perm, _ := tools.PermissionForTenant(tenant, name)
		toolList = append(toolList, bus.CapabilityTool{
			Name:        name,
			Description: def.Description,
			Permission:  string(perm),
		})
	}

	adapters := ai.Adapters()
	adapterList := make([]bus.CapabilityAdapter, 0, len(adapters))
	for _, a := range adapters {
		models := a.Models()
		mids := make([]string, 0, len(models))
		for _, m := range models {
			mids = append(mids, m.ID)
		}
		adapterList = append(adapterList, bus.CapabilityAdapter{
			ID:      string(a.ID()),
			BaseURL: a.BaseURL(),
			Models:  mids,
		})
	}

	return bus.Reply(s.bus, e.TraceID, http.StatusOK, bus.CapabilitiesReply{
		Tools:     toolList,
		Resources: resource.Types(),
		Adapters:  adapterList,
	}, "")
}

func (s *Service) onRoutineList(_ context.Context, e bus.Event[bus.RoutineListRequest]) error {
	sess, ok := s.sessionByID(e.Payload.ID)
	if !ok {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, []bus.Routine(nil), "unknown agent "+e.Payload.ID)
	}
	return bus.Reply(s.bus, e.TraceID, http.StatusOK, sess.listRoutines(), "")
}

func (s *Service) onRoutineCreate(_ context.Context, e bus.Event[bus.RoutineCreateRequest]) error {
	sess, ok := s.sessionByID(e.Payload.ID)
	if !ok {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, bus.Routine{}, "unknown agent "+e.Payload.ID)
	}
	title := strings.TrimSpace(e.Payload.Title)
	prompt := strings.TrimSpace(e.Payload.Prompt)
	if title == "" || prompt == "" {
		return bus.Reply(s.bus, e.TraceID, http.StatusBadRequest, bus.Routine{}, "title and prompt are required")
	}
	if e.Payload.IntervalSec < 0 {
		return bus.Reply(s.bus, e.TraceID, http.StatusBadRequest, bus.Routine{}, "intervalSec must be >= 0")
	}
	entry := &routineEntry{
		data: bus.Routine{
			ID:          newRoutineID(),
			Title:       title,
			Prompt:      prompt,
			IntervalSec: e.Payload.IntervalSec,
			CreatedAt:   time.Now().UTC(),
		},
	}
	if entry.data.IntervalSec > 0 {
		entry.stopCh = make(chan struct{})
		go s.runRoutineTicker(sess, entry)
	}
	sess.routinesMu.Lock()
	sess.routines = append(sess.routines, entry)
	created := entry.data
	sess.routinesMu.Unlock()
	return bus.Reply(s.bus, e.TraceID, http.StatusCreated, created, "")
}

func (s *Service) onRoutineDelete(_ context.Context, e bus.Event[bus.RoutineDeleteRequest]) error {
	sess, ok := s.sessionByID(e.Payload.ID)
	if !ok {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, struct{}{}, "unknown agent "+e.Payload.ID)
	}
	if !sess.deleteRoutine(e.Payload.RoutineID) {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, struct{}{}, "unknown routine "+e.Payload.RoutineID)
	}
	return bus.Reply(s.bus, e.TraceID, http.StatusOK, struct{}{}, "")
}

func (s *Service) onRoutineRun(_ context.Context, e bus.Event[bus.RoutineRunRequest]) error {
	sess, ok := s.sessionByID(e.Payload.ID)
	if !ok {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, bus.RunStartReply{}, "unknown agent "+e.Payload.ID)
	}
	entry, ok := sess.findRoutine(e.Payload.RoutineID)
	if !ok {
		return bus.Reply(s.bus, e.TraceID, http.StatusNotFound, bus.RunStartReply{}, "unknown routine "+e.Payload.RoutineID)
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
	routineID := entry.data.ID
	prompt := entry.data.Prompt
	go s.executeRun(sess, runCtx, cancel, runID, prompt, true, func(err error) {
		sess.recordRoutineRun(routineID, err)
	})
	return nil
}

func (s *Service) runRoutineTicker(sess *session, entry *routineEntry) {
	ticker := time.NewTicker(time.Duration(entry.data.IntervalSec) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-entry.stopCh:
			return
		case <-ticker.C:
			select {
			case sess.slot <- struct{}{}:
			default:
				// Skip tick while another cycle is already running.
				continue
			}
			runID := bus.NewTraceID()
			runCtx, cancel := context.WithCancel(context.Background())
			sess.setRun(runID, cancel)
			s.executeRun(sess, runCtx, cancel, runID, entry.data.Prompt, false, func(err error) {
				sess.recordRoutineRun(entry.data.ID, err)
			})
		}
	}
}

func summaryOf(sess *session) bus.SessionSummary {
	_, updatedAt := sessionTimes(sess)
	msgs := projectHistory(sess.loop.History())
	return bus.SessionSummary{
		ID:           sess.loop.ID(),
		TenantID:     sess.tenant,
		Role:         sess.opts.Role,
		Adapter:      string(sess.opts.Adapter),
		Model:        sess.opts.Model,
		Workspace:    sess.opts.Workspace,
		ApprovalMode: string(sess.loop.ApprovalMode()),
		LastMessage:  lastMessagePreview(msgs),
		UpdatedAt:    updatedAt,
		Running:      sess.isRunning(),
	}
}

func sessionTimes(sess *session) (createdAt, updatedAt time.Time) {
	var snap struct {
		CreatedAt time.Time `json:"createdAt"`
		UpdatedAt time.Time `json:"updatedAt"`
	}
	if raw, err := sess.loop.Context().Snapshot(); err == nil {
		_ = json.Unmarshal(raw, &snap)
	}
	return snap.CreatedAt, snap.UpdatedAt
}

func projectHistory(inputs []ai.Input) []bus.HistoryMessage {
	out := make([]bus.HistoryMessage, 0)
	var current *bus.HistoryMessage
	ensureAssistant := func() *bus.HistoryMessage {
		if current == nil {
			out = append(out, bus.HistoryMessage{Role: "assistant"})
			current = &out[len(out)-1]
		}
		return current
	}

	for _, in := range inputs {
		switch v := in.(type) {
		case ai.Message:
			switch v.Role {
			case ai.RoleUser:
				current = nil
				out = append(out, bus.HistoryMessage{Role: "user", Text: v.Content})
			case ai.RoleAssistant:
				msg := ensureAssistant()
				if msg.Text != "" && v.Content != "" {
					msg.Text += "\n\n" + v.Content
				} else if v.Content != "" {
					msg.Text = v.Content
				}
			case ai.RoleNotification:
				current = nil
				out = append(out, bus.HistoryMessage{Role: "notification", Text: v.Content})
			}
		case ai.Reasoning:
			text := v.Content
			if text == "" {
				text = v.Summary
			}
			if text == "" {
				continue
			}
			msg := ensureAssistant()
			if msg.Reasoning != "" {
				msg.Reasoning += "\n" + text
			} else {
				msg.Reasoning = text
			}
		case ai.ToolCall:
			msg := ensureAssistant()
			msg.Tools = append(msg.Tools, bus.HistoryToolCall{
				CallID:    v.CallID,
				Name:      v.Name,
				Arguments: v.Arguments,
			})
		case ai.ToolResult:
			msg := ensureAssistant()
			matched := false
			for i := range msg.Tools {
				if v.CallID != "" && msg.Tools[i].CallID == v.CallID {
					msg.Tools[i].Output = v.Output
					msg.Tools[i].HasOutput = true
					matched = true
					break
				}
			}
			if !matched {
				msg.Tools = append(msg.Tools, bus.HistoryToolCall{
					CallID:    v.CallID,
					Name:      "tool",
					Output:    v.Output,
					HasOutput: true,
				})
			}
		}
	}
	return out
}

func lastMessagePreview(msgs []bus.HistoryMessage) string {
	for i := len(msgs) - 1; i >= 0; i-- {
		m := msgs[i]
		if text := strings.TrimSpace(m.Text); text != "" {
			return text
		}
		if len(m.Tools) > 0 {
			return "Used " + m.Tools[len(m.Tools)-1].Name
		}
	}
	return ""
}

func newRoutineID() string {
	var b [6]byte
	if _, err := rand.Read(b[:]); err != nil {
		for i := range b {
			b[i] = byte(i*173 + 29)
		}
	}
	return "rtn_" + hex.EncodeToString(b[:])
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
