package web

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func (s *Server) uiIndex(c *gin.Context) {
	renderTemplate(c, http.StatusOK, "index.html", nil)
}

func (s *Server) uiListAgents(c *gin.Context) {
	q := strings.TrimSpace(c.Query("q"))
	active := strings.TrimSpace(c.Query("active"))
	items, err := s.listUIAgents(c.Request.Context(), callerFromContext(c), q)
	if err != nil {
		writeStatusError(c, err, uiError)
		return
	}
	renderTemplate(c, http.StatusOK, "agent_list", uiAgentListData{
		Agents:   items,
		ActiveID: active,
		Query:    q,
	})
}

func (s *Server) uiCreateAgent(c *gin.Context) {
	caller := callerFromContext(c)
	tenant, err := resolveTargetTenant(caller, c.PostForm("tenantID"))
	if err != nil {
		writeStatusError(c, err, uiError)
		return
	}
	req := webproto.SessionCreateRequest{
		TenantID:     tenant,
		Adapter:      strings.TrimSpace(c.PostForm("adapter")),
		Model:        strings.TrimSpace(c.PostForm("model")),
		APIKey:       strings.TrimSpace(c.PostForm("apiKey")),
		BaseURL:      strings.TrimSpace(c.PostForm("baseURL")),
		Role:         strings.TrimSpace(c.PostForm("role")),
		Workspace:    strings.TrimSpace(c.PostForm("workspace")),
		ApprovalMode: webproto.ApprovalMode(strings.TrimSpace(c.PostForm("approvalMode"))),
	}
	if req.Adapter == "" || req.Model == "" {
		uiError(c, http.StatusBadRequest, "adapter and model are required")
		return
	}

	callCtx, cancel := withDefaultTimeout(c.Request.Context(), defaultCreateTimeout)
	defer cancel()
	created, err := rpc.Call[webproto.SessionCreateRequest, webproto.SessionSummary](
		callCtx, s.buses.Bus(req.TenantID), rpc.EventSessionCreate, req,
	)
	if err != nil {
		writeStatusError(c, err, uiError)
		return
	}

	s.rememberTenant(created.ID, created.TenantID)

	displayName := displayRole(created.Role)
	c.Header("HX-Trigger", marshalHeaderJSON(map[string]any{
		"agent-created": map[string]any{
			"id":        created.ID,
			"name":      displayName,
			"meta":      created.Adapter + " · " + created.Model,
			"workspace": created.Workspace,
			"variant":   avatarVariant(created.ID),
		},
	}))
	items, err := s.listUIAgents(c.Request.Context(), caller, "")
	if err != nil {
		writeStatusError(c, err, uiError)
		return
	}
	renderTemplate(c, http.StatusOK, "agent_list", uiAgentListData{
		Agents:   items,
		ActiveID: created.ID,
	})
}

func (s *Server) uiInspector(c *gin.Context) {
	id := c.Param("id")
	showSettings := c.Query("settings") == "1"
	s.renderInspector(c, id, showSettings)
}

func (s *Server) uiPatchAgent(c *gin.Context) {
	id, tenant, ok := s.resolveAgent(c, uiError)
	if !ok {
		return
	}
	mode := webproto.ApprovalMode(strings.TrimSpace(c.PostForm("approvalMode")))
	if mode == "" {
		uiError(c, http.StatusBadRequest, "approvalMode must be non-empty")
		return
	}
	if _, ok := callAgent[webproto.SessionPatchRequest, webproto.SessionPatchReply](
		s, c, tenant, rpc.EventSessionPatch, webproto.SessionPatchRequest{
			ID:           id,
			ApprovalMode: &mode,
		}, uiError,
	); !ok {
		return
	}
	s.renderInspector(c, id, true)
}

func (s *Server) uiDeleteAgent(c *gin.Context) {
	id, ok := s.deleteAgentSession(c, uiError)
	if !ok {
		return
	}
	c.Header("HX-Trigger", marshalHeaderJSON(map[string]any{
		"agent-deleted": map[string]string{"id": id},
	}))
	c.Status(http.StatusOK)
}

func (s *Server) uiResolveApproval(c *gin.Context) {
	id, tenant, ok := s.resolveAgent(c, uiError)
	if !ok {
		return
	}
	approvedVal, err := strconv.ParseBool(strings.TrimSpace(c.PostForm("approved")))
	if err != nil {
		uiError(c, http.StatusBadRequest, "approved must be true or false")
		return
	}
	rememberVal, _ := strconv.ParseBool(strings.TrimSpace(c.PostForm("remember")))
	reason := strings.TrimSpace(c.PostForm("reason"))

	res, ok := callAgent[webproto.ApprovalResolveRequest, webproto.ApprovalResolution](
		s, c, tenant, rpc.EventApprovalResolve, webproto.ApprovalResolveRequest{
			ID:       id,
			CallID:   c.Param("callID"),
			Approved: &approvedVal,
			Remember: rememberVal,
			Reason:   reason,
		}, uiError,
	)
	if !ok {
		return
	}
	renderTemplate(c, http.StatusOK, "approval_resolved", res)
}

func (s *Server) uiCapabilities(c *gin.Context) {
	caps, ok := s.loadCapabilities(c, uiError)
	if !ok {
		return
	}
	renderTemplate(c, http.StatusOK, "capabilities_list", caps)
}

func (s *Server) uiCreateRoutine(c *gin.Context) {
	id, tenant, ok := s.resolveAgent(c, uiError)
	if !ok {
		return
	}
	var intervalSec int
	if rawInterval := strings.TrimSpace(c.PostForm("intervalSec")); rawInterval != "" {
		parsed, err := strconv.Atoi(rawInterval)
		if err != nil {
			uiError(c, http.StatusBadRequest, "invalid intervalSec")
			return
		}
		intervalSec = parsed
	}
	if _, ok := callAgent[webproto.RoutineCreateRequest, webproto.Routine](
		s, c, tenant, rpc.EventRoutineCreate, webproto.RoutineCreateRequest{
			ID:          id,
			Title:       strings.TrimSpace(c.PostForm("title")),
			Prompt:      strings.TrimSpace(c.PostForm("prompt")),
			IntervalSec: intervalSec,
		}, uiError,
	); !ok {
		return
	}
	s.renderRoutines(c, tenant, id)
}

func (s *Server) uiDeleteRoutine(c *gin.Context) {
	id, tenant, ok := s.deleteAgentRoutine(c, uiError)
	if !ok {
		return
	}
	s.renderRoutines(c, tenant, id)
}
