// Package web exposes the agent over HTTP with gin: create sessions, run
// full agent cycles as SSE streams, inspect and remove them.
//
// Endpoints:
//
//	POST   /api/agents                      create a session (loop.Options from JSON)
//	GET    /api/agents                      list sessions
//	GET    /api/agents/:id                  session detail (budget, audit size, approvals, config)
//	PATCH  /api/agents/:id                  update mutable session settings (approvalMode)
//	DELETE /api/agents/:id                  remove the session; closes the tenant bus
//	                                        when it hosts no other session
//	POST   /api/agents/:id/runs             {"input": …} → text/event-stream, one event
//	                                        per loop.Event, ending with "done" or "error"
//	GET    /api/agents/:id/approvals        list pending tool approval requests
//	POST   /api/agents/:id/approvals/:callID approve or deny a pending tool call
//
// Adapters and meta tools register via blank imports in the binary's main
// package (see pkg/loop). One cycle runs at a time per session; a second
// concurrent POST run gets 409. Client disconnects cancel the in-flight
// cycle through the request context.
package web

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"

	"github.com/gin-gonic/gin"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/loop"
	"anyagent/pkg/tools"
)

// Server is the gin HTTP surface over a set of agent sessions. Create with
// New; mount with Routes.
type Server struct {
	buses  *bus.Manager
	engine *gin.Engine

	routesOnce sync.Once

	mu       sync.Mutex
	sessions map[string]*session
}

// session pairs a loop with its single-run slot and creation options for
// the detail endpoint.
type session struct {
	loop   *loop.Loop
	slot   chan struct{}
	opts   loop.Options
	tenant string
}

// New builds the server over buses. Session buses come from the same
// manager, so config events and agent events share one bus per tenant.
func New(buses *bus.Manager) *Server {
	s := &Server{
		buses:    buses,
		engine:   gin.New(),
		sessions: map[string]*session{},
	}
	s.engine.Use(gin.Recovery())
	s.Routes()
	return s
}

// Routes registers every endpoint; idempotent, the engine is ready to
// mount right after New.
func (s *Server) Routes() *gin.Engine {
	s.routesOnce.Do(s.registerRoutes)
	return s.engine
}

func (s *Server) registerRoutes() {
	api := s.engine.Group("/api")
	api.POST("/agents", s.createAgent)
	api.GET("/agents", s.listAgents)
	api.GET("/agents/:id", s.getAgent)
	api.PATCH("/agents/:id", s.updateAgent)
	api.DELETE("/agents/:id", s.deleteAgent)
	api.POST("/agents/:id/runs", s.runAgent)
	api.GET("/agents/:id/approvals", s.listApprovals)
	api.POST("/agents/:id/approvals/:callID", s.resolveApproval)
}

// createAgentBody mirrors loop.Options for the wire; omits runtime-only
// defaults the server fills in.
type createAgentBody struct {
	TenantID     string `json:"tenantID"`
	Adapter      string `json:"adapter"`
	Model        string `json:"model"`
	APIKey       string `json:"apiKey"`
	BaseURL      string `json:"baseURL"`
	Effort       string `json:"effort"`
	Role         string `json:"role"`
	Style        string `json:"style"`
	Workspace    string `json:"workspace"`
	MaxTurns     int    `json:"maxTurns"`
	ApprovalMode string `json:"approvalMode"`
}

func (s *Server) createAgent(c *gin.Context) {
	var body createAgentBody
	if err := c.ShouldBindJSON(&body); err != nil {
		jsonError(c, http.StatusBadRequest, err.Error())
		return
	}
	opts := loop.Options{
		TenantID:     body.TenantID,
		Adapter:      ai.AdapterID(body.Adapter),
		Model:        body.Model,
		APIKey:       body.APIKey,
		BaseURL:      body.BaseURL,
		Effort:       ai.Effort(body.Effort),
		Role:         body.Role,
		Style:        body.Style,
		Workspace:    body.Workspace,
		MaxTurns:     body.MaxTurns,
		ApprovalMode: tools.ApprovalMode(body.ApprovalMode),
	}
	if opts.TenantID == "" {
		opts.TenantID = "default"
	}
	l, err := loop.New(s.buses.Bus(opts.TenantID), opts)
	if err != nil {
		jsonError(c, http.StatusBadRequest, err.Error())
		return
	}
	sess := &session{loop: l, slot: make(chan struct{}, 1), opts: opts, tenant: opts.TenantID}
	s.mu.Lock()
	s.sessions[l.ID()] = sess
	s.mu.Unlock()
	c.JSON(http.StatusCreated, gin.H{"id": l.ID(), "tenantID": sess.tenant, "approvalMode": l.ApprovalMode()})
}

func (s *Server) listAgents(c *gin.Context) {
	s.mu.Lock()
	ids := make([]gin.H, 0, len(s.sessions))
	for _, sess := range s.sessions {
		ids = append(ids, agentSummary(sess))
	}
	s.mu.Unlock()
	c.JSON(http.StatusOK, ids)
}

func (s *Server) getAgent(c *gin.Context) {
	sess, ok := s.sessionByID(c.Param("id"))
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+c.Param("id"))
		return
	}
	ctx := sess.loop.Context()
	c.JSON(http.StatusOK, gin.H{
		"id":               sess.loop.ID(),
		"tenantID":         sess.tenant,
		"adapter":          sess.opts.Adapter,
		"model":            sess.opts.Model,
		"maxTurns":         sess.loop.MaxTurns(),
		"approvalMode":     sess.loop.ApprovalMode(),
		"pendingApprovals": sess.loop.PendingApprovals(),
		"rememberedTools":  sess.loop.RememberedTools(),
		"budget":           ctx.Budget,
		"createdAt":        ctx.CreatedAt,
		"updatedAt":        ctx.UpdatedAt,
		"auditEntries":     len(ctx.Audit()),
	})
}

func (s *Server) updateAgent(c *gin.Context) {
	sess, ok := s.sessionByID(c.Param("id"))
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+c.Param("id"))
		return
	}
	var body struct {
		ApprovalMode *string `json:"approvalMode"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		jsonError(c, http.StatusBadRequest, err.Error())
		return
	}
	if body.ApprovalMode == nil || *body.ApprovalMode == "" {
		jsonError(c, http.StatusBadRequest, "approvalMode must be non-empty")
		return
	}
	if err := sess.loop.SetApprovalMode(tools.ApprovalMode(*body.ApprovalMode)); err != nil {
		jsonError(c, http.StatusBadRequest, err.Error())
		return
	}
	c.JSON(http.StatusOK, gin.H{"id": sess.loop.ID(), "approvalMode": sess.loop.ApprovalMode()})
}

func (s *Server) deleteAgent(c *gin.Context) {
	id := c.Param("id")
	s.mu.Lock()
	sess, ok := s.sessions[id]
	if !ok {
		s.mu.Unlock()
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
		return
	}
	delete(s.sessions, id)
	tenant := sess.tenant
	remaining := 0
	for _, other := range s.sessions {
		if other.tenant == tenant {
			remaining++
		}
	}
	s.mu.Unlock()
	sess.loop.CancelApprovals("agent session deleted")
	// The tenant bus dies only with its last session; closing it earlier
	// would kill the tracks and executors of the surviving sessions.
	if remaining == 0 {
		s.buses.CloseTenant(tenant)
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) runAgent(c *gin.Context) {
	sess, ok := s.sessionByID(c.Param("id"))
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+c.Param("id"))
		return
	}
	var body struct {
		Input string `json:"input"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		jsonError(c, http.StatusBadRequest, err.Error())
		return
	}
	if body.Input == "" {
		jsonError(c, http.StatusBadRequest, "input must be non-empty")
		return
	}

	// One cycle at a time per session; the run holds the slot for its
	// lifetime so session mutations and concurrent runs serialize.
	select {
	case sess.slot <- struct{}{}:
		defer func() { <-sess.slot }()
	default:
		jsonError(c, http.StatusConflict, "agent is running a cycle")
		return
	}

	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("X-Accel-Buffering", "no")
	c.Writer.WriteHeaderNow()

	emit := func(e loop.Event) {
		data, err := json.Marshal(e)
		if err != nil {
			return
		}
		fmt.Fprintf(c.Writer, "data: %s\n\n", data)
		c.Writer.Flush()
	}

	if err := sess.loop.Run(c.Request.Context(), body.Input, emit); err != nil {
		data, _ := json.Marshal(gin.H{"type": "error", "output": err.Error()})
		fmt.Fprintf(c.Writer, "data: %s\n\n", data)
		c.Writer.Flush()
	}
}

func (s *Server) listApprovals(c *gin.Context) {
	sess, ok := s.sessionByID(c.Param("id"))
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+c.Param("id"))
		return
	}
	c.JSON(http.StatusOK, sess.loop.PendingApprovals())
}

func (s *Server) resolveApproval(c *gin.Context) {
	sess, ok := s.sessionByID(c.Param("id"))
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+c.Param("id"))
		return
	}
	var body struct {
		Approved *bool  `json:"approved"`
		Remember bool   `json:"remember"`
		Reason   string `json:"reason"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		jsonError(c, http.StatusBadRequest, err.Error())
		return
	}
	if body.Approved == nil {
		jsonError(c, http.StatusBadRequest, "approved is required")
		return
	}
	res, err := sess.loop.ResolveApproval(c.Param("callID"), tools.ApprovalDecision{
		Approved: *body.Approved,
		Remember: body.Remember,
		Reason:   body.Reason,
	})
	if err != nil {
		if errors.Is(err, tools.ErrApprovalNotFound) {
			jsonError(c, http.StatusNotFound, err.Error())
			return
		}
		jsonError(c, http.StatusBadRequest, err.Error())
		return
	}
	c.JSON(http.StatusOK, res)
}

func (s *Server) sessionByID(id string) (*session, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[id]
	return sess, ok
}

func agentSummary(sess *session) gin.H {
	return gin.H{
		"id": sess.loop.ID(), "tenantID": sess.tenant,
		"adapter": sess.opts.Adapter, "model": sess.opts.Model,
		"approvalMode": sess.loop.ApprovalMode(),
	}
}

func jsonError(c *gin.Context, status int, msg string) {
	c.JSON(status, gin.H{"error": msg})
}
