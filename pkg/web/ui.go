package web

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"html/template"
	"io/fs"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"anyagent/frontend"
	"anyagent/pkg/bus"
)

var (
	uiTemplates = template.Must(template.New("").Funcs(template.FuncMap{
		"formatInterval": formatInterval,
		"formatTime":     formatShortTime,
		"join":           strings.Join,
	}).ParseFS(frontend.FS, "templates/*.html"))
	uiStaticFS = mustSubFS(frontend.FS, "static")
)

func mustSubFS(fsys fs.FS, dir string) fs.FS {
	sub, err := fs.Sub(fsys, dir)
	if err != nil {
		panic("web: embed subfs " + dir + ": " + err.Error())
	}
	return sub
}

type uiAgentItem struct {
	bus.SessionSummary
	DisplayName   string
	Preview       string
	TimeLabel     string
	AvatarVariant int
}

type uiAgentListData struct {
	Agents   []uiAgentItem
	ActiveID string
	Query    string
}

type uiInspectorData struct {
	Detail          bus.SessionDetail
	DisplayName     string
	BudgetSummary   string
	RememberedTools []string
	Routines        uiRoutinesData
	ShowSettings    bool
}

type uiRoutinesData struct {
	AgentID  string
	Routines []bus.Routine
}

func (s *Server) registerUIRoutes() {
	s.engine.GET("/", s.uiIndex)
	s.engine.StaticFS("/static", http.FS(uiStaticFS))

	ui := s.engine.Group("/ui")
	ui.GET("/capabilities", s.uiCapabilities)
	ui.GET("/agents", s.uiListAgents)
	ui.POST("/agents", s.uiCreateAgent)
	ui.GET("/agents/:id/inspector", s.uiInspector)
	ui.PATCH("/agents/:id", s.uiPatchAgent)
	ui.DELETE("/agents/:id", s.uiDeleteAgent)
	ui.POST("/agents/:id/approvals/:callID", s.uiResolveApproval)
	ui.POST("/agents/:id/routines", s.uiCreateRoutine)
	ui.DELETE("/agents/:id/routines/:routineID", s.uiDeleteRoutine)
}

func (s *Server) uiIndex(c *gin.Context) {
	renderTemplate(c, http.StatusOK, "index.html", nil)
}

func (s *Server) uiListAgents(c *gin.Context) {
	q := strings.TrimSpace(c.Query("q"))
	active := strings.TrimSpace(c.Query("active"))
	items := s.listUIAgents(c.Request.Context(), q)
	renderTemplate(c, http.StatusOK, "agent_list", uiAgentListData{
		Agents:   items,
		ActiveID: active,
		Query:    q,
	})
}

func (s *Server) uiCreateAgent(c *gin.Context) {
	req := bus.SessionCreateRequest{
		TenantID:     strings.TrimSpace(c.PostForm("tenantID")),
		Adapter:      strings.TrimSpace(c.PostForm("adapter")),
		Model:        strings.TrimSpace(c.PostForm("model")),
		APIKey:       strings.TrimSpace(c.PostForm("apiKey")),
		BaseURL:      strings.TrimSpace(c.PostForm("baseURL")),
		Role:         strings.TrimSpace(c.PostForm("role")),
		Workspace:    strings.TrimSpace(c.PostForm("workspace")),
		ApprovalMode: strings.TrimSpace(c.PostForm("approvalMode")),
	}
	if req.TenantID == "" {
		req.TenantID = "default"
	}
	if req.Adapter == "" || req.Model == "" {
		c.String(http.StatusBadRequest, "adapter and model are required")
		return
	}

	status, created, errMsg, err := bus.Call[bus.SessionCreateRequest, bus.SessionSummary](
		c.Request.Context(), s.buses.Bus(req.TenantID), bus.EventSessionCreate, req,
	)
	if err != nil {
		c.String(status, err.Error())
		return
	}
	if status != http.StatusCreated {
		c.String(status, errMsg)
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
	items := s.listUIAgents(c.Request.Context(), "")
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
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		renderTemplate(c, http.StatusOK, "inspector_empty", nil)
		return
	}
	mode := strings.TrimSpace(c.PostForm("approvalMode"))
	if mode == "" {
		c.String(http.StatusBadRequest, "approvalMode must be non-empty")
		return
	}
	status, _, errMsg, err := bus.Call[bus.SessionPatchRequest, bus.SessionPatchReply](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventSessionPatch, bus.SessionPatchRequest{
			ID:           id,
			ApprovalMode: &mode,
		},
	)
	if err != nil {
		c.String(status, err.Error())
		return
	}
	if status != http.StatusOK {
		c.String(status, errMsg)
		return
	}
	s.renderInspector(c, id, true)
}

func (s *Server) uiDeleteAgent(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		c.String(http.StatusNotFound, "unknown agent "+id)
		return
	}
	status, deleted, errMsg, err := bus.Call[bus.SessionDeleteRequest, bus.SessionDeleteReply](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventSessionDelete, bus.SessionDeleteRequest{ID: id},
	)
	if err != nil {
		c.String(status, err.Error())
		return
	}
	s.forgetTenant(id)
	if status != http.StatusOK {
		c.String(status, errMsg)
		return
	}
	if deleted.Remaining == 0 {
		s.buses.CloseTenant(tenant)
	}
	triggerPayload, _ := json.Marshal(map[string]any{
		"agent-deleted": map[string]string{"id": id},
	})
	c.Header("HX-Trigger", string(triggerPayload))
	c.Status(http.StatusOK)
}

func (s *Server) uiResolveApproval(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		c.String(http.StatusNotFound, "unknown agent "+id)
		return
	}
	approvedVal, err := strconv.ParseBool(strings.TrimSpace(c.PostForm("approved")))
	if err != nil {
		c.String(http.StatusBadRequest, "approved must be true or false")
		return
	}
	rememberVal, _ := strconv.ParseBool(strings.TrimSpace(c.PostForm("remember")))
	reason := strings.TrimSpace(c.PostForm("reason"))

	status, res, errMsg, err := bus.Call[bus.ApprovalResolveRequest, bus.ApprovalVerdict](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventApprovalResolve, bus.ApprovalResolveRequest{
			ID:       id,
			CallID:   c.Param("callID"),
			Approved: &approvedVal,
			Remember: rememberVal,
			Reason:   reason,
		},
	)
	if err != nil {
		c.String(status, err.Error())
		return
	}
	if status != http.StatusOK {
		c.String(status, errMsg)
		return
	}
	renderTemplate(c, http.StatusOK, "approval_resolved", res)
}

func (s *Server) uiCapabilities(c *gin.Context) {
	tenantID := strings.TrimSpace(c.Query("tenantID"))
	status, caps, errMsg, err := s.fetchCapabilities(c.Request.Context(), tenantID)
	if err != nil {
		c.String(status, err.Error())
		return
	}
	if status != http.StatusOK {
		c.String(status, errMsg)
		return
	}
	renderTemplate(c, http.StatusOK, "capabilities_list", caps)
}

func (s *Server) uiCreateRoutine(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		c.String(http.StatusNotFound, "unknown agent "+id)
		return
	}
	intervalSec, err := strconv.Atoi(strings.TrimSpace(c.PostForm("intervalSec")))
	if err != nil {
		intervalSec = 0
	}
	status, _, errMsg, err := bus.Call[bus.RoutineCreateRequest, bus.Routine](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventRoutineCreate, bus.RoutineCreateRequest{
			ID:          id,
			Title:       strings.TrimSpace(c.PostForm("title")),
			Prompt:      strings.TrimSpace(c.PostForm("prompt")),
			IntervalSec: intervalSec,
		},
	)
	if err != nil {
		c.String(status, err.Error())
		return
	}
	if status != http.StatusCreated {
		c.String(status, errMsg)
		return
	}
	s.renderRoutines(c, tenant, id)
}

func (s *Server) uiDeleteRoutine(c *gin.Context) {
	id := c.Param("id")
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		c.String(http.StatusNotFound, "unknown agent "+id)
		return
	}
	status, _, errMsg, err := bus.Call[bus.RoutineDeleteRequest, struct{}](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventRoutineDelete, bus.RoutineDeleteRequest{
			ID:        id,
			RoutineID: c.Param("routineID"),
		},
	)
	if err != nil {
		c.String(status, err.Error())
		return
	}
	if status != http.StatusOK {
		c.String(status, errMsg)
		return
	}
	s.renderRoutines(c, tenant, id)
}

func (s *Server) renderRoutines(c *gin.Context, tenant, id string) {
	status, list, errMsg, err := bus.Call[bus.RoutineListRequest, []bus.Routine](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventRoutineList, bus.RoutineListRequest{ID: id},
	)
	if err != nil {
		c.String(status, err.Error())
		return
	}
	if status != http.StatusOK {
		c.String(status, errMsg)
		return
	}
	renderTemplate(c, http.StatusOK, "routines_panel", uiRoutinesData{
		AgentID:  id,
		Routines: list,
	})
}

func (s *Server) renderInspector(c *gin.Context, id string, showSettings bool) {
	tenant, ok := s.resolveTenant(c.Request.Context(), id)
	if !ok {
		renderTemplate(c, http.StatusOK, "inspector_empty", nil)
		return
	}
	status, detail, _, err := bus.Call[bus.SessionGetRequest, bus.SessionDetail](
		c.Request.Context(), s.buses.Bus(tenant), bus.EventSessionGet, bus.SessionGetRequest{ID: id},
	)
	if err != nil || status != http.StatusOK {
		if status == http.StatusNotFound {
			s.forgetTenant(id)
		}
		renderTemplate(c, http.StatusOK, "inspector_empty", nil)
		return
	}
	remembered := make([]string, 0, len(detail.RememberedTools))
	for name, allowed := range detail.RememberedTools {
		if allowed {
			remembered = append(remembered, name)
		} else {
			remembered = append(remembered, name+" (denied)")
		}
	}
	sort.Strings(remembered)
	renderTemplate(c, http.StatusOK, "inspector_detail", uiInspectorData{
		Detail:          detail,
		DisplayName:     displayRole(detail.Role),
		BudgetSummary:   formatBudgetSummary(detail.Budget),
		RememberedTools: remembered,
		Routines: uiRoutinesData{
			AgentID:  detail.ID,
			Routines: detail.Routines,
		},
		ShowSettings: showSettings,
	})
}

func (s *Server) listUIAgents(ctx context.Context, query string) []uiAgentItem {
	raw := s.collectAgents(ctx)
	ql := strings.ToLower(query)
	out := make([]uiAgentItem, 0, len(raw))
	for _, item := range raw {
		name := displayRole(item.Role)
		if ql != "" {
			haystack := strings.ToLower(name + " " + item.ID + " " + item.Adapter + " " + item.Model + " " + item.TenantID + " " + item.Workspace)
			if !strings.Contains(haystack, ql) {
				continue
			}
		}
		preview := strings.TrimSpace(item.LastMessage)
		if preview == "" {
			preview = item.Adapter + " · " + item.Model
		}
		timeLabel := formatShortTime(item.UpdatedAt)
		if timeLabel == "" {
			timeLabel = item.TenantID
		}
		out = append(out, uiAgentItem{
			SessionSummary: item,
			DisplayName:    name,
			Preview:        preview,
			TimeLabel:      timeLabel,
			AvatarVariant:  avatarVariant(item.ID),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *Server) collectAgents(ctx context.Context) []bus.SessionSummary {
	tenants := s.buses.Tenants()
	out := make([]bus.SessionSummary, 0)
	for _, tid := range tenants {
		status, items, _, err := bus.Call[bus.SessionListRequest, []bus.SessionSummary](
			ctx, s.buses.Bus(tid), bus.EventSessionList, bus.SessionListRequest{},
		)
		if err == nil && status == http.StatusOK {
			for _, item := range items {
				s.rememberTenant(item.ID, item.TenantID)
			}
			out = append(out, items...)
		}
	}
	return out
}

func displayRole(role string) string {
	if name := strings.TrimSpace(role); name != "" {
		return name
	}
	return "New Bot"
}

func avatarVariant(id string) int {
	var h int
	for i := 0; i < len(id); i++ {
		h = h*31 + int(id[i])
	}
	if h < 0 {
		h = -h
	}
	return h % 4
}

func formatBudgetSummary(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var b struct {
		Limit          int `json:"Limit"`
		UsedPrompt     int `json:"UsedPrompt"`
		UsedCompletion int `json:"UsedCompletion"`
	}
	if err := json.Unmarshal(raw, &b); err != nil {
		return ""
	}
	used := b.UsedPrompt + b.UsedCompletion
	if b.Limit > 0 {
		return fmt.Sprintf("%d / %d tok", used, b.Limit)
	}
	if used > 0 {
		return fmt.Sprintf("%d tok (%d in · %d out)", used, b.UsedPrompt, b.UsedCompletion)
	}
	return "0 tok (unlimited)"
}

func formatInterval(sec int) string {
	if sec <= 0 {
		return "Manual"
	}
	if sec%60 == 0 {
		return fmt.Sprintf("Every %dm", sec/60)
	}
	return fmt.Sprintf("Every %ds", sec)
}

func formatShortTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Local().Format("3:04 PM")
}

func renderTemplate(c *gin.Context, status int, name string, data any) {
	var buf bytes.Buffer
	if err := uiTemplates.ExecuteTemplate(&buf, name, data); err != nil {
		c.String(http.StatusInternalServerError, "template error: %v", err)
		return
	}
	c.Data(status, "text/html; charset=utf-8", buf.Bytes())
}

// marshalHeaderJSON marshals v as ASCII-only JSON so HTTP response headers
// (decoded as ISO-8859-1 by XHR/htmx) never mojibake UTF-8 characters.
func marshalHeaderJSON(v any) string {
	raw, _ := json.Marshal(v)
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range string(raw) {
		if r < 0x80 {
			b.WriteRune(r)
			continue
		}
		if r <= 0xFFFF {
			fmt.Fprintf(&b, "\\u%04x", r)
			continue
		}
		r -= 0x10000
		fmt.Fprintf(&b, "\\u%04x\\u%04x", 0xD800+(r>>10), 0xDC00+(r&0x3FF))
	}
	return b.String()
}
