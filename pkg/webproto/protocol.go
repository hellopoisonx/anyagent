// Package webproto defines the wire-owned web-to-worker RPC protocol and HTTP
// DTOs carried over pkg/bus and REST/SSE endpoints, with zero dependencies on
// execution runtime packages (pkg/loop, pkg/agent, pkg/tools, pkg/ai).
package webproto

import "time"

type Role string

const (
	RoleSystem       Role = "system"
	RoleDeveloper    Role = "developer"
	RoleUser         Role = "user"
	RoleAssistant    Role = "assistant"
	RoleNotification Role = "notification"
)

type Effort string

const (
	EffortNone    Effort = "none"
	EffortMinimal Effort = "minimal"
	EffortLow     Effort = "low"
	EffortMedium  Effort = "medium"
	EffortHigh    Effort = "high"
	EffortMax     Effort = "max"
)

type Permission string

const (
	PermRead  Permission = "read"
	PermWrite Permission = "write"
	PermExec  Permission = "exec"
)

type ApprovalMode string

const (
	ApprovalYolo     ApprovalMode = "yolo"
	ApprovalWrite    ApprovalMode = "write"
	ApprovalReadOnly ApprovalMode = "read_only"
	ApprovalAsk      ApprovalMode = "ask"
)

type EventKind string

const (
	KindTurn             EventKind = "turn"
	KindText             EventKind = "text"
	KindReasoning        EventKind = "reasoning"
	KindToolCall         EventKind = "tool_call"
	KindApprovalRequired EventKind = "approval_required"
	KindApprovalResolved EventKind = "approval_resolved"
	KindToolResult       EventKind = "tool_result"
	KindDone             EventKind = "done"
	KindError            EventKind = "error"
)

// TokenBudget tracks cumulative usage against a total limit
// (prompt+completion). Limit 0 means unlimited.
type TokenBudget struct {
	Limit          int `json:"limit"`
	UsedPrompt     int `json:"usedPrompt"`
	UsedCompletion int `json:"usedCompletion"`
}

type RunEvent struct {
	Type       EventKind  `json:"type"`
	Turn       int        `json:"turn,omitempty"`
	Delta      string     `json:"delta,omitempty"`
	CallID     string     `json:"callID,omitempty"`
	Name       string     `json:"name,omitempty"`
	Arguments  string     `json:"arguments,omitempty"`
	Permission Permission `json:"permission,omitempty"`
	Approved   *bool      `json:"approved,omitempty"`
	Remember   bool       `json:"remember,omitempty"`
	Output     string     `json:"output,omitempty"`
}

type ApprovalRequest struct {
	CallID     string     `json:"callID"`
	Name       string     `json:"name"`
	Arguments  string     `json:"arguments"`
	Permission Permission `json:"permission"`
	CreatedAt  time.Time  `json:"createdAt"`
}

type ApprovalDecision struct {
	Approved bool   `json:"approved"`
	Remember bool   `json:"remember,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

type ApprovalResolution struct {
	CallID   string `json:"callID"`
	Name     string `json:"name"`
	Approved bool   `json:"approved"`
	Remember bool   `json:"remember,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

type SessionCreateRequest struct {
	TenantID     string       `json:"tenantID,omitempty"`
	Adapter      string       `json:"adapter"`
	Model        string       `json:"model"`
	APIKey       string       `json:"apiKey,omitempty"`
	BaseURL      string       `json:"baseURL,omitempty"`
	Effort       Effort       `json:"effort,omitempty"`
	Role         string       `json:"role,omitempty"`
	Style        string       `json:"style,omitempty"`
	Workspace    string       `json:"workspace,omitempty"`
	MaxTurns     int          `json:"maxTurns,omitempty"`
	ApprovalMode ApprovalMode `json:"approvalMode,omitempty"`
}

type SessionSummary struct {
	ID           string       `json:"id"`
	TenantID     string       `json:"tenantID"`
	Role         string       `json:"role,omitempty"`
	Adapter      string       `json:"adapter"`
	Model        string       `json:"model"`
	Workspace    string       `json:"workspace,omitempty"`
	ApprovalMode ApprovalMode `json:"approvalMode"`
	LastMessage  string       `json:"lastMessage,omitempty"`
	UpdatedAt    time.Time    `json:"updatedAt,omitempty"`
	Running      bool         `json:"running,omitempty"`
}

type SessionDetail struct {
	ID               string            `json:"id"`
	TenantID         string            `json:"tenantID"`
	Role             string            `json:"role,omitempty"`
	Adapter          string            `json:"adapter"`
	Model            string            `json:"model"`
	Workspace        string            `json:"workspace,omitempty"`
	MaxTurns         int               `json:"maxTurns"`
	ApprovalMode     ApprovalMode      `json:"approvalMode"`
	Running          bool              `json:"running,omitempty"`
	PendingApprovals []ApprovalRequest `json:"pendingApprovals"`
	RememberedTools  map[string]bool   `json:"rememberedTools"`
	Routines         []Routine         `json:"routines,omitempty"`
	Budget           TokenBudget       `json:"budget"`
	CreatedAt        time.Time         `json:"createdAt"`
	UpdatedAt        time.Time         `json:"updatedAt"`
	EventCount       int               `json:"eventCount"`
}

type SessionListRequest struct{}

type SessionGetRequest struct {
	ID string `json:"id"`
}

type SessionPatchRequest struct {
	ID           string        `json:"id,omitempty"`
	ApprovalMode *ApprovalMode `json:"approvalMode,omitempty"`
}

type SessionPatchReply struct {
	ID           string       `json:"id"`
	ApprovalMode ApprovalMode `json:"approvalMode"`
}

type SessionDeleteRequest struct {
	ID string `json:"id"`
}

type SessionDeleteReply struct {
	Remaining int `json:"remaining"`
}

type RunRequest struct {
	Input string `json:"input"`
}

type RunStartRequest struct {
	ID    string `json:"id"`
	Input string `json:"input"`
}

type RunStartReply struct {
	RunID string `json:"runID"`
}

type RunFrame struct {
	Event *RunEvent `json:"event,omitempty"`
	EOF   bool      `json:"eof,omitempty"`
}

type RunCancelRequest struct {
	ID    string `json:"id"`
	RunID string `json:"runID"`
}

type ApprovalListRequest struct {
	ID string `json:"id"`
}

type ApprovalResolveRequest struct {
	ID       string `json:"id"`
	CallID   string `json:"callID"`
	Approved *bool  `json:"approved,omitempty"`
	Remember bool   `json:"remember,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

type SessionHistoryRequest struct {
	ID string `json:"id"`
}

type HistoryToolCall struct {
	CallID    string `json:"callID,omitempty"`
	Name      string `json:"name"`
	Arguments string `json:"arguments,omitempty"`
	Output    string `json:"output,omitempty"`
	HasOutput bool   `json:"hasOutput,omitempty"`
}

type HistoryMessage struct {
	Role      Role              `json:"role"`
	Text      string            `json:"text,omitempty"`
	Reasoning string            `json:"reasoning,omitempty"`
	Tools     []HistoryToolCall `json:"tools,omitempty"`
}

type SessionHistoryReply struct {
	CreatedAt time.Time        `json:"createdAt"`
	Running   bool             `json:"running,omitempty"`
	Messages  []HistoryMessage `json:"messages"`
}

type CapabilitiesRequest struct {
	TenantID string `json:"tenantID,omitempty"`
}

type CapabilityTool struct {
	Name        string     `json:"name"`
	Description string     `json:"description,omitempty"`
	Permission  Permission `json:"permission,omitempty"`
}

type CapabilityAdapter struct {
	ID      string   `json:"id"`
	BaseURL string   `json:"baseURL,omitempty"`
	Models  []string `json:"models,omitempty"`
}

type CapabilitiesReply struct {
	Tools     []CapabilityTool    `json:"tools"`
	Resources []string            `json:"resources"`
	Adapters  []CapabilityAdapter `json:"adapters"`
}

type Routine struct {
	ID          string    `json:"id"`
	Title       string    `json:"title"`
	Prompt      string    `json:"prompt"`
	IntervalSec int       `json:"intervalSec"`
	CreatedAt   time.Time `json:"createdAt"`
	LastRunAt   time.Time `json:"lastRunAt,omitempty"`
	LastError   string    `json:"lastError,omitempty"`
}

type RoutineListRequest struct {
	ID string `json:"id"`
}

type RoutineCreateRequest struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Prompt      string `json:"prompt"`
	IntervalSec int    `json:"intervalSec"`
}

type RoutineDeleteRequest struct {
	ID        string `json:"id"`
	RoutineID string `json:"routineID"`
}

type RoutineRunRequest struct {
	ID        string `json:"id"`
	RoutineID string `json:"routineID"`
}
