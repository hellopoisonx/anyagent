package web

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func (s *Server) createAgent(c *gin.Context) {
	var body webproto.SessionCreateRequest
	if !bindJSON(c, &body) {
		return
	}
	tenant, err := resolveTargetTenant(callerFromContext(c), body.TenantID)
	if err != nil {
		writeStatusError(c, err, jsonError)
		return
	}
	body.TenantID = tenant

	callCtx, cancel := withDefaultTimeout(c.Request.Context(), defaultCreateTimeout)
	defer cancel()
	created, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](
		callCtx, s.buses.Bus(body.TenantID), rpc.EventSessionCreate, body,
	)
	if err != nil {
		writeStatusError(c, err, jsonError)
		return
	}
	s.rememberTenant(created.ID, created.TenantID)
	c.JSON(http.StatusCreated, created)
}

func (s *Server) listAgents(c *gin.Context) {
	items, err := s.collectAgents(c.Request.Context(), callerFromContext(c))
	if err != nil {
		writeStatusError(c, err, jsonError)
		return
	}
	c.JSON(http.StatusOK, items)
}

func (s *Server) getAgent(c *gin.Context) {
	id, tenant, ok := s.resolveAgent(c, jsonError)
	if !ok {
		return
	}
	detail, ok := callAgent[webproto.SessionGetRequest, webproto.SessionDetail](
		s, c, tenant, rpc.EventSessionGet, webproto.SessionGetRequest{ID: id}, s.forgetOn404(id, jsonError),
	)
	if !ok {
		return
	}
	c.JSON(http.StatusOK, detail)
}

func (s *Server) patchAgent(c *gin.Context) {
	id, tenant, ok := s.resolveAgent(c, jsonError)
	if !ok {
		return
	}
	var body struct {
		ApprovalMode *webproto.ApprovalMode `json:"approvalMode"`
	}
	if !bindJSON(c, &body) {
		return
	}
	if body.ApprovalMode == nil || *body.ApprovalMode == "" {
		jsonError(c, http.StatusBadRequest, "approvalMode must be non-empty")
		return
	}
	updated, ok := callAgent[webproto.SessionPatchRequest, webproto.SessionPatchReply](
		s, c, tenant, rpc.EventSessionPatch, webproto.SessionPatchRequest{
			ID:           id,
			ApprovalMode: body.ApprovalMode,
		}, jsonError,
	)
	if !ok {
		return
	}
	c.JSON(http.StatusOK, updated)
}

func (s *Server) deleteAgent(c *gin.Context) {
	if _, ok := s.deleteAgentSession(c, jsonError); !ok {
		return
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) getCapabilities(c *gin.Context) {
	caps, ok := s.loadCapabilities(c, jsonError)
	if !ok {
		return
	}
	c.JSON(http.StatusOK, caps)
}

func (s *Server) getAgentMessages(c *gin.Context) {
	id, tenant, ok := s.resolveAgent(c, jsonError)
	if !ok {
		return
	}
	history, ok := callAgent[webproto.SessionHistoryRequest, webproto.SessionHistoryReply](
		s, c, tenant, rpc.EventSessionHistory, webproto.SessionHistoryRequest{ID: id}, jsonError,
	)
	if !ok {
		return
	}
	if history.Messages == nil {
		history.Messages = []webproto.HistoryMessage{}
	}
	c.JSON(http.StatusOK, history)
}

func (s *Server) listApprovals(c *gin.Context) {
	id, tenant, ok := s.resolveAgent(c, jsonError)
	if !ok {
		return
	}
	pending, ok := callAgent[webproto.ApprovalListRequest, []webproto.ApprovalRequest](
		s, c, tenant, rpc.EventApprovalList, webproto.ApprovalListRequest{ID: id}, jsonError,
	)
	if !ok {
		return
	}
	if pending == nil {
		pending = []webproto.ApprovalRequest{}
	}
	c.JSON(http.StatusOK, pending)
}

func (s *Server) resolveApproval(c *gin.Context) {
	id, tenant, ok := s.resolveAgent(c, jsonError)
	if !ok {
		return
	}
	var body struct {
		Approved *bool  `json:"approved"`
		Remember bool   `json:"remember"`
		Reason   string `json:"reason"`
	}
	if !bindJSON(c, &body) {
		return
	}
	if body.Approved == nil {
		jsonError(c, http.StatusBadRequest, "approved is required")
		return
	}
	res, ok := callAgent[webproto.ApprovalResolveRequest, webproto.ApprovalResolution](
		s, c, tenant, rpc.EventApprovalResolve, webproto.ApprovalResolveRequest{
			ID:       id,
			CallID:   c.Param("callID"),
			Approved: body.Approved,
			Remember: body.Remember,
			Reason:   body.Reason,
		}, jsonError,
	)
	if !ok {
		return
	}
	c.JSON(http.StatusOK, res)
}
