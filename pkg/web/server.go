// Package web exposes the agent over HTTP with gin: create sessions, run
// full agent cycles as SSE streams, inspect and remove them.
//
// Endpoints:
//
//	POST   /api/agents                      create a session
//	GET    /api/agents                      list sessions
//	GET    /api/agents/:id                  session detail (budget, audit size, approvals, config)
//	PATCH  /api/agents/:id                  update mutable session settings (approvalMode)
//	DELETE /api/agents/:id                  remove the session; closes the tenant bus
//	                                        when it hosts no other session
//	POST   /api/agents/:id/runs                 {"input": …} → text/event-stream, ending
//	                                            with "done" or "error"
//	GET    /api/agents/:id/messages             conversation history from ctxmgr.Track
//	GET    /api/agents/:id/approvals            list pending tool approval requests
//	POST   /api/agents/:id/approvals/:callID    approve or deny a pending tool call
//	GET    /api/agents/:id/routines             list server-managed routines
//	POST   /api/agents/:id/routines             create a routine
//	DELETE /api/agents/:id/routines/:routineID  delete a routine
//	POST   /api/agents/:id/routines/:routineID/run  trigger a routine as SSE stream
//	GET    /api/capabilities                    registered tools, resources, and AI adapters
//
// Server interacts exclusively with pkg/bus (request/reply + stream events) and
// holds no direct reference to loop, tools, or Kubernetes sandbox workers.
package web

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"anyagent/pkg/bus"
)

// Server is the gin HTTP surface decoupled over a multi-tenant bus.Manager.
type Server struct {
	buses  *bus.Manager
	engine *gin.Engine

	routesOnce sync.Once

	mu           sync.RWMutex
	agentTenants map[string]string // session ID -> owning tenant ID
}

// New builds the HTTP server over buses.
func New(buses *bus.Manager) *Server {
	s := &Server{
		buses:        buses,
		engine:       gin.New(),
		agentTenants: make(map[string]string),
	}
	s.engine.Use(gin.Recovery())
	s.Routes()
	return s
}

// Routes registers every endpoint; idempotent, ready right after New.
func (s *Server) Routes() *gin.Engine {
	s.routesOnce.Do(s.registerRoutes)
	return s.engine
}

func (s *Server) registerRoutes() {
	api := s.engine.Group("/api")
	api.GET("/capabilities", s.getCapabilities)
	api.POST("/agents", s.createAgent)
	api.GET("/agents", s.listAgents)
	api.GET("/agents/:id", s.getAgent)
	api.PATCH("/agents/:id", s.updateAgent)
	api.DELETE("/agents/:id", s.deleteAgent)
	api.GET("/agents/:id/messages", s.getAgentMessages)
	api.POST("/agents/:id/runs", s.runAgent)
	api.GET("/agents/:id/approvals", s.listApprovals)
	api.POST("/agents/:id/approvals/:callID", s.resolveApproval)
	api.GET("/agents/:id/routines", s.listRoutines)
	api.POST("/agents/:id/routines", s.createRoutine)
	api.DELETE("/agents/:id/routines/:routineID", s.deleteRoutine)
	api.POST("/agents/:id/routines/:routineID/run", s.runRoutine)
	s.registerUIRoutes()
}

func (s *Server) createAgent(c *gin.Context) {
	var body bus.SessionCreateRequest
	if err := c.ShouldBindJSON(&body); err != nil {
		jsonError(c, http.StatusBadRequest, err.Error())
		return
	}
	if body.TenantID == "" {
		body.TenantID = "default"
	}
	status, created, errMsg, err := bus.Call[bus.SessionCreateRequest, bus.SessionSummary](
		c.Request.Context(), s.buses.Bus(body.TenantID), bus.EventSessionCreate, body,
	)
	if err != nil {
		jsonError(c, status, err.Error())
		return
	}
	if status != http.StatusCreated {
		jsonError(c, status, errMsg)
		return
	}
	s.rememberTenant(created.ID, created.TenantID)
	resp := gin.H{
		"id":           created.ID,
		"tenantID":     created.TenantID,
		"role":         created.Role,
		"approvalMode": created.ApprovalMode,
	}
	if created.Workspace != "" {
		resp["workspace"] = created.Workspace
	}
	c.JSON(http.StatusCreated, resp)
}

func (s *Server) listAgents(c *gin.Context) {
	c.JSON(http.StatusOK, s.collectAgents(c.Request.Context()))
}

func (s *Server) getAgent(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
		return
	}
	status, detail, errMsg, err := bus.Call[bus.SessionGetRequest, bus.SessionDetail](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventSessionGet, bus.SessionGetRequest{ID: id},
	)
	if err != nil {
		jsonError(c, status, err.Error())
		return
	}
	if status != http.StatusOK {
		if status == http.StatusNotFound {
			s.forgetTenant(id)
		}
		jsonError(c, status, errMsg)
		return
	}
	c.JSON(http.StatusOK, detail)
}

func (s *Server) updateAgent(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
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
	status, updated, errMsg, err := bus.Call[bus.SessionPatchRequest, bus.SessionPatchReply](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventSessionPatch, bus.SessionPatchRequest{
			ID:           id,
			ApprovalMode: body.ApprovalMode,
		},
	)
	if err != nil {
		jsonError(c, status, err.Error())
		return
	}
	if status != http.StatusOK {
		jsonError(c, status, errMsg)
		return
	}
	c.JSON(http.StatusOK, updated)
}

func (s *Server) deleteAgent(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
		return
	}
	status, deleted, errMsg, err := bus.Call[bus.SessionDeleteRequest, bus.SessionDeleteReply](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventSessionDelete, bus.SessionDeleteRequest{ID: id},
	)
	if err != nil {
		jsonError(c, status, err.Error())
		return
	}
	s.forgetTenant(id)
	if status != http.StatusOK {
		jsonError(c, status, errMsg)
		return
	}
	// Close the tenant bus (and tear down its sandbox) only when its last session dies.
	if deleted.Remaining == 0 {
		s.buses.CloseTenant(tenant)
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) getCapabilities(c *gin.Context) {
	tenantID := strings.TrimSpace(c.Query("tenantID"))
	status, caps, errMsg, err := s.fetchCapabilities(c.Request.Context(), tenantID)
	if err != nil {
		jsonError(c, status, err.Error())
		return
	}
	if status != http.StatusOK {
		jsonError(c, status, errMsg)
		return
	}
	c.JSON(http.StatusOK, caps)
}

func (s *Server) fetchCapabilities(ctx context.Context, tenantID string) (int, bus.CapabilitiesReply, string, error) {
	if tenantID == "" {
		tenantID = "default"
	}
	busTenant := tenantID
	tenants := s.buses.Tenants()
	if len(tenants) > 0 {
		found := false
		for _, t := range tenants {
			if t == tenantID {
				found = true
				break
			}
		}
		if !found {
			busTenant = tenants[0]
		}
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return bus.Call[bus.CapabilitiesRequest, bus.CapabilitiesReply](
		callCtx, s.buses.Bus(busTenant), bus.EventCapabilities, bus.CapabilitiesRequest{TenantID: tenantID},
	)
}

func (s *Server) getAgentMessages(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
		return
	}
	status, history, errMsg, err := bus.Call[bus.SessionHistoryRequest, bus.SessionHistoryReply](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventSessionHistory, bus.SessionHistoryRequest{ID: id},
	)
	if err != nil {
		jsonError(c, status, err.Error())
		return
	}
	if status != http.StatusOK {
		jsonError(c, status, errMsg)
		return
	}
	if history.Messages == nil {
		history.Messages = []bus.HistoryMessage{}
	}
	c.JSON(http.StatusOK, history)
}

func (s *Server) runAgent(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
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
	s.streamBusRun(c, tenant, id, func(tb *bus.Bus, runID string) (int, string, error) {
		status, _, errMsg, err := bus.CallWithTrace[bus.RunStartRequest, bus.RunStartReply](
			c.Request.Context(), tb, runID, bus.EventRunStart, bus.RunStartRequest{ID: id, Input: body.Input},
		)
		return status, errMsg, err
	})
}

func (s *Server) streamBusRun(c *gin.Context, tenant, id string, start func(tb *bus.Bus, runID string) (int, string, error)) {
	tb := s.buses.Bus(tenant)
	runID := bus.NewTraceID()
	done := make(chan struct{})
	frames := make(chan bus.RunFrame, 256)
	unsub := bus.Subscribe[bus.RunFrame](tb, string(bus.EventRunFrame), func(_ context.Context, e bus.Event[bus.RunFrame]) error {
		if e.TraceID != runID {
			return nil
		}
		select {
		case frames <- e.Payload:
		case <-done:
		}
		return nil
	})
	defer func() {
		close(done)
		unsub()
	}()

	status, errMsg, err := start(tb, runID)
	if err != nil {
		if c.Request.Context().Err() != nil {
			return
		}
		jsonError(c, status, err.Error())
		return
	}
	if status != http.StatusOK {
		jsonError(c, status, errMsg)
		return
	}

	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("X-Accel-Buffering", "no")
	c.Writer.WriteHeaderNow()

	for {
		select {
		case frame := <-frames:
			if len(frame.Data) > 0 {
				fmt.Fprintf(c.Writer, "data: %s\n\n", frame.Data)
				c.Writer.Flush()
			}
			if frame.EOF {
				return
			}
		case <-c.Request.Context().Done():
			cancelCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, _ = bus.Publish(tb, bus.WithTrace(cancelCtx, runID), bus.EventRunCancel, bus.QueueWebControl, bus.RunCancelRequest{
				ID:    id,
				RunID: runID,
			})
			cancel()
			return
		}
	}
}

func (s *Server) listRoutines(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
		return
	}
	status, list, errMsg, err := bus.Call[bus.RoutineListRequest, []bus.Routine](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventRoutineList, bus.RoutineListRequest{ID: id},
	)
	if err != nil {
		jsonError(c, status, err.Error())
		return
	}
	if status != http.StatusOK {
		jsonError(c, status, errMsg)
		return
	}
	if list == nil {
		list = []bus.Routine{}
	}
	c.JSON(http.StatusOK, list)
}

func (s *Server) createRoutine(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
		return
	}
	var body struct {
		Title       string `json:"title"`
		Prompt      string `json:"prompt"`
		IntervalSec int    `json:"intervalSec"`
	}
	if err := c.ShouldBindJSON(&body); err != nil {
		jsonError(c, http.StatusBadRequest, err.Error())
		return
	}
	status, created, errMsg, err := bus.Call[bus.RoutineCreateRequest, bus.Routine](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventRoutineCreate, bus.RoutineCreateRequest{
			ID:          id,
			Title:       body.Title,
			Prompt:      body.Prompt,
			IntervalSec: body.IntervalSec,
		},
	)
	if err != nil {
		jsonError(c, status, err.Error())
		return
	}
	if status != http.StatusCreated {
		jsonError(c, status, errMsg)
		return
	}
	c.JSON(http.StatusCreated, created)
}

func (s *Server) deleteRoutine(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
		return
	}
	status, _, errMsg, err := bus.Call[bus.RoutineDeleteRequest, struct{}](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventRoutineDelete, bus.RoutineDeleteRequest{
			ID:        id,
			RoutineID: c.Param("routineID"),
		},
	)
	if err != nil {
		jsonError(c, status, err.Error())
		return
	}
	if status != http.StatusOK {
		jsonError(c, status, errMsg)
		return
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) runRoutine(c *gin.Context) {
	id := c.Param("id")
	routineID := c.Param("routineID")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
		return
	}
	s.streamBusRun(c, tenant, id, func(tb *bus.Bus, runID string) (int, string, error) {
		status, _, errMsg, err := bus.CallWithTrace[bus.RoutineRunRequest, bus.RunStartReply](
			c.Request.Context(), tb, runID, bus.EventRoutineRun, bus.RoutineRunRequest{
				ID:        id,
				RoutineID: routineID,
			},
		)
		return status, errMsg, err
	})
}

func (s *Server) listApprovals(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
		return
	}
	status, pending, errMsg, err := bus.Call[bus.ApprovalListRequest, []bus.ApprovalPending](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventApprovalList, bus.ApprovalListRequest{ID: id},
	)
	if err != nil {
		jsonError(c, status, err.Error())
		return
	}
	if status != http.StatusOK {
		jsonError(c, status, errMsg)
		return
	}
	if pending == nil {
		pending = []bus.ApprovalPending{}
	}
	c.JSON(http.StatusOK, pending)
}

func (s *Server) resolveApproval(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		jsonError(c, http.StatusNotFound, "unknown agent "+id)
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
	status, res, errMsg, err := bus.Call[bus.ApprovalResolveRequest, bus.ApprovalVerdict](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventApprovalResolve, bus.ApprovalResolveRequest{
			ID:       id,
			CallID:   c.Param("callID"),
			Approved: body.Approved,
			Remember: body.Remember,
			Reason:   body.Reason,
		},
	)
	if err != nil {
		jsonError(c, status, err.Error())
		return
	}
	if status != http.StatusOK {
		jsonError(c, status, errMsg)
		return
	}
	c.JSON(http.StatusOK, res)
}

func (s *Server) rememberTenant(agentID, tenantID string) {
	if agentID == "" || tenantID == "" {
		return
	}
	s.mu.Lock()
	s.agentTenants[agentID] = tenantID
	s.mu.Unlock()
}

func (s *Server) forgetTenant(agentID string) {
	s.mu.Lock()
	delete(s.agentTenants, agentID)
	s.mu.Unlock()
}

func (s *Server) resolveTenant(ctx context.Context, agentID string) (string, bool) {
	s.mu.RLock()
	tid, ok := s.agentTenants[agentID]
	s.mu.RUnlock()
	if ok {
		return tid, true
	}
	for _, candidate := range s.buses.Tenants() {
		status, detail, _, err := bus.Call[bus.SessionGetRequest, bus.SessionDetail](
			ctx, s.buses.Bus(candidate), bus.EventSessionGet, bus.SessionGetRequest{ID: agentID},
		)
		if err == nil && status == http.StatusOK {
			s.rememberTenant(agentID, detail.TenantID)
			return detail.TenantID, true
		}
	}
	return "", false
}

func jsonError(c *gin.Context, status int, msg string) {
	c.JSON(status, gin.H{"error": msg})
}
