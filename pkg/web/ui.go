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
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"anyagent/frontend"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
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
	webproto.SessionSummary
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
	Detail          webproto.SessionDetail
	DisplayName     string
	BudgetSummary   string
	RememberedTools []string
	Routines        uiRoutinesData
	ShowSettings    bool
}

type uiRoutinesData struct {
	AgentID  string
	Routines []webproto.Routine
}

func (s *Server) registerUIRoutes() {
	s.engine.GET("/", s.rateLimitMiddleware(), s.uiIndex)
	s.engine.StaticFS("/static", http.FS(uiStaticFS))

	ui := s.engine.Group("/ui", s.authMiddleware(), s.rateLimitMiddleware())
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

func (s *Server) renderRoutines(c *gin.Context, tenant, id string) {
	list, ok := callAgent[webproto.RoutineListRequest, []webproto.Routine](
		s, c, tenant, rpc.EventRoutineList, webproto.RoutineListRequest{ID: id}, uiError,
	)
	if !ok {
		return
	}
	renderTemplate(c, http.StatusOK, "routines_panel", uiRoutinesData{
		AgentID:  id,
		Routines: list,
	})
}

func (s *Server) renderInspector(c *gin.Context, id string, showSettings bool) {
	tenant, err := s.resolveTenant(c.Request.Context(), callerFromContext(c), id)
	if err != nil {
		status, msg := rpc.StatusCode(err)
		if status == http.StatusNotFound {
			renderTemplate(c, http.StatusOK, "inspector_empty", nil)
			return
		}
		uiError(c, status, msg)
		return
	}
	detail, ok := callAgent[webproto.SessionGetRequest, webproto.SessionDetail](
		s, c, tenant, rpc.EventSessionGet, webproto.SessionGetRequest{ID: id},
		func(c *gin.Context, status int, msg string) {
			if status == http.StatusNotFound {
				s.forgetTenant(id)
				renderTemplate(c, http.StatusOK, "inspector_empty", nil)
				return
			}
			uiError(c, status, msg)
		},
	)
	if !ok {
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

func (s *Server) listUIAgents(ctx context.Context, caller Caller, query string) ([]uiAgentItem, error) {
	raw, err := s.collectAgents(ctx, caller)
	if err != nil {
		return nil, err
	}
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
	return out, nil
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

func formatBudgetSummary(b webproto.TokenBudget) string {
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

func uiError(c *gin.Context, status int, msg string) {
	c.String(status, msg)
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
