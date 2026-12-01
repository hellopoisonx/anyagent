package bus

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// Dedicated per-tenant bus queue keys so web control/reply traffic never
// blocks or interleaves with an agent's ctxmgr/loop FIFO queue.
const (
	QueueWebControl = "_web.ctl"
	QueueWebReply   = "_web.reply"
)

// StreamQueue returns the ordered SSE event queue key for one agent session.
func StreamQueue(sessionID string) string {
	return "_web.stream." + sessionID
}

// Web <-> Worker bus RPC and stream event types.
const (
	EventSessionCreate   Type = "web.session.create"
	EventSessionList     Type = "web.session.list"
	EventSessionGet      Type = "web.session.get"
	EventSessionPatch    Type = "web.session.patch"
	EventSessionDelete   Type = "web.session.delete"
	EventSessionHistory  Type = "web.session.history"
	EventCapabilities    Type = "web.session.capabilities"
	EventRoutineList     Type = "web.session.routine.list"
	EventRoutineCreate   Type = "web.session.routine.create"
	EventRoutineDelete   Type = "web.session.routine.delete"
	EventRoutineRun      Type = "web.session.routine.run"
	EventRunStart        Type = "web.run.start"
	EventRunFrame        Type = "web.run.frame"
	EventRunCancel       Type = "web.run.cancel"
	EventApprovalList    Type = "web.approval.list"
	EventApprovalResolve Type = "web.approval.resolve"
	EventReply           Type = "web.reply"
)

// SessionCreateRequest asks a tenant worker to initialize a new agent session.
type SessionCreateRequest struct {
	TenantID     string `json:"tenantID"`
	Adapter      string `json:"adapter"`
	Model        string `json:"model"`
	APIKey       string `json:"apiKey,omitempty"`
	BaseURL      string `json:"baseURL,omitempty"`
	Effort       string `json:"effort,omitempty"`
	Role         string `json:"role,omitempty"`
	Style        string `json:"style,omitempty"`
	Workspace    string `json:"workspace,omitempty"`
	MaxTurns     int    `json:"maxTurns,omitempty"`
	ApprovalMode string `json:"approvalMode,omitempty"`
}

// SessionSummary is the wire representation returned by create and list.
type SessionSummary struct {
	ID           string    `json:"id"`
	TenantID     string    `json:"tenantID"`
	Role         string    `json:"role,omitempty"`
	Adapter      string    `json:"adapter"`
	Model        string    `json:"model"`
	Workspace    string    `json:"workspace,omitempty"`
	ApprovalMode string    `json:"approvalMode"`
	LastMessage  string    `json:"lastMessage,omitempty"`
	UpdatedAt    time.Time `json:"updatedAt,omitempty"`
	Running      bool      `json:"running,omitempty"`
}

// ApprovalPending describes an unsettled tool approval prompt.
type ApprovalPending struct {
	CallID     string    `json:"callID"`
	Name       string    `json:"name"`
	Arguments  string    `json:"arguments"`
	Permission string    `json:"permission"`
	CreatedAt  time.Time `json:"createdAt"`
}

// ApprovalVerdict describes a settled tool approval decision.
type ApprovalVerdict struct {
	CallID   string `json:"callID"`
	Name     string `json:"name"`
	Approved bool   `json:"approved"`
	Remember bool   `json:"remember,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// SessionDetail is the full session state returned by GET /api/agents/:id.
type SessionDetail struct {
	ID               string            `json:"id"`
	TenantID         string            `json:"tenantID"`
	Role             string            `json:"role,omitempty"`
	Adapter          string            `json:"adapter"`
	Model            string            `json:"model"`
	Workspace        string            `json:"workspace,omitempty"`
	MaxTurns         int               `json:"maxTurns"`
	ApprovalMode     string            `json:"approvalMode"`
	Running          bool              `json:"running,omitempty"`
	PendingApprovals []ApprovalPending `json:"pendingApprovals"`
	RememberedTools  map[string]bool   `json:"rememberedTools"`
	Routines         []Routine         `json:"routines,omitempty"`
	Budget           json.RawMessage   `json:"budget"`
	CreatedAt        time.Time         `json:"createdAt"`
	UpdatedAt        time.Time         `json:"updatedAt"`
	AuditEntries     int               `json:"auditEntries"`
}

// SessionListRequest queries all sessions hosted by one tenant worker.
type SessionListRequest struct{}

// SessionGetRequest queries detail for one session ID.
type SessionGetRequest struct {
	ID string `json:"id"`
}

// SessionPatchRequest updates mutable session fields.
type SessionPatchRequest struct {
	ID           string  `json:"id"`
	ApprovalMode *string `json:"approvalMode,omitempty"`
}

// SessionPatchReply confirms updated session fields.
type SessionPatchReply struct {
	ID           string `json:"id"`
	ApprovalMode string `json:"approvalMode"`
}

// SessionDeleteRequest removes one session from the worker.
type SessionDeleteRequest struct {
	ID string `json:"id"`
}

// SessionDeleteReply reports how many sessions remain in the tenant after deletion.
type SessionDeleteReply struct {
	Remaining int `json:"remaining"`
}

// RunStartRequest initiates one streaming agent cycle correlated by TraceID.
type RunStartRequest struct {
	ID    string `json:"id"`
	Input string `json:"input"`
}

// RunStartReply acknowledges that the run slot was acquired.
type RunStartReply struct {
	RunID string `json:"runID"`
}

// RunFrame carries one serialized SSE event (or EOF marker) for an active run.
type RunFrame struct {
	Data json.RawMessage `json:"data,omitempty"`
	EOF  bool            `json:"eof,omitempty"`
}

// RunCancelRequest cancels an in-flight run when the HTTP SSE client disconnects.
type RunCancelRequest struct {
	ID    string `json:"id"`
	RunID string `json:"runID"`
}

// ApprovalListRequest queries pending tool approvals for one session.
type ApprovalListRequest struct {
	ID string `json:"id"`
}

// ApprovalResolveRequest submits a user approval decision for callID.
type ApprovalResolveRequest struct {
	ID       string `json:"id"`
	CallID   string `json:"callID"`
	Approved *bool  `json:"approved,omitempty"`
	Remember bool   `json:"remember,omitempty"`
	Reason   string `json:"reason,omitempty"`
}

// SessionHistoryRequest queries user-visible conversation messages for one session.
type SessionHistoryRequest struct {
	ID string `json:"id"`
}

// HistoryToolCall describes one tool invocation and its synchronous output.
type HistoryToolCall struct {
	CallID    string `json:"callID,omitempty"`
	Name      string `json:"name"`
	Arguments string `json:"arguments,omitempty"`
	Output    string `json:"output,omitempty"`
	HasOutput bool   `json:"hasOutput,omitempty"`
}

// HistoryMessage is one user, assistant, or notification entry reconstructed
// from the session's checkpoint chain.
type HistoryMessage struct {
	Role      string            `json:"role"`
	Text      string            `json:"text,omitempty"`
	Reasoning string            `json:"reasoning,omitempty"`
	Tools     []HistoryToolCall `json:"tools,omitempty"`
}

// SessionHistoryReply returns the session's conversation transcript.
type SessionHistoryReply struct {
	CreatedAt time.Time        `json:"createdAt"`
	Running   bool             `json:"running,omitempty"`
	Messages  []HistoryMessage `json:"messages"`
}

// CapabilitiesRequest queries registered tools, resources, and AI adapters.
type CapabilitiesRequest struct {
	TenantID string `json:"tenantID,omitempty"`
}

// CapabilityTool describes one enabled tool visible to a tenant.
type CapabilityTool struct {
	Name        string `json:"name"`
	Description string `json:"description,omitempty"`
	Permission  string `json:"permission,omitempty"`
}

// CapabilityAdapter describes one registered AI adapter and its model catalog.
type CapabilityAdapter struct {
	ID      string   `json:"id"`
	BaseURL string   `json:"baseURL,omitempty"`
	Models  []string `json:"models,omitempty"`
}

// CapabilitiesReply reports live backend runtime capabilities.
type CapabilitiesReply struct {
	Tools     []CapabilityTool    `json:"tools"`
	Resources []string            `json:"resources"`
	Adapters  []CapabilityAdapter `json:"adapters"`
}

// Routine describes a server-managed recurring or manual prompt trigger for one session.
type Routine struct {
	ID          string    `json:"id"`
	Title       string    `json:"title"`
	Prompt      string    `json:"prompt"`
	IntervalSec int       `json:"intervalSec"`
	CreatedAt   time.Time `json:"createdAt"`
	LastRunAt   time.Time `json:"lastRunAt,omitempty"`
	LastError   string    `json:"lastError,omitempty"`
}

// RoutineListRequest lists routines configured on one session.
type RoutineListRequest struct {
	ID string `json:"id"`
}

// RoutineCreateRequest creates a routine on one session.
type RoutineCreateRequest struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Prompt      string `json:"prompt"`
	IntervalSec int    `json:"intervalSec"`
}

// RoutineDeleteRequest deletes a routine from one session.
type RoutineDeleteRequest struct {
	ID        string `json:"id"`
	RoutineID string `json:"routineID"`
}

// RoutineRunRequest triggers a routine immediately as a streamed run.
type RoutineRunRequest struct {
	ID        string `json:"id"`
	RoutineID string `json:"routineID"`
}

// ReplyEnvelope wraps a TraceID-correlated worker response.
type ReplyEnvelope struct {
	Status int             `json:"status"`
	Error  string          `json:"error,omitempty"`
	Data   json.RawMessage `json:"data,omitempty"`
}

// NewTraceID generates a 16-byte hex correlation ID.
func NewTraceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		for i := range b {
			b[i] = byte(i*131 + 17)
		}
	}
	return hex.EncodeToString(b[:])
}

// CallWithTrace publishes req on QueueWebControl correlated by traceID and
// awaits the matching ReplyEnvelope on QueueWebReply.
func CallWithTrace[Req, Resp any](ctx context.Context, b *Bus, traceID string, typ Type, req Req) (int, Resp, string, error) {
	var zero Resp
	if traceID == "" {
		traceID = NewTraceID()
	}
	ch := make(chan ReplyEnvelope, 1)
	unsub := Subscribe[ReplyEnvelope](b, string(EventReply), func(_ context.Context, e Event[ReplyEnvelope]) error {
		if e.TraceID == traceID {
			select {
			case ch <- e.Payload:
			default:
			}
		}
		return nil
	})
	defer unsub()

	if _, err := Publish(b, WithTrace(ctx, traceID), typ, QueueWebControl, req); err != nil {
		return http.StatusServiceUnavailable, zero, "", err
	}

	select {
	case env := <-ch:
		if env.Error != "" || len(env.Data) == 0 {
			return env.Status, zero, env.Error, nil
		}
		var out Resp
		if err := json.Unmarshal(env.Data, &out); err != nil {
			return http.StatusInternalServerError, zero, "", fmt.Errorf("bus: decode %s reply: %w", typ, err)
		}
		return env.Status, out, "", nil
	case <-ctx.Done():
		return http.StatusGatewayTimeout, zero, "", ctx.Err()
	}
}

// Call executes a TraceID-correlated request/reply round trip on b.
func Call[Req, Resp any](ctx context.Context, b *Bus, typ Type, req Req) (int, Resp, string, error) {
	return CallWithTrace[Req, Resp](ctx, b, NewTraceID(), typ, req)
}

// Reply publishes a TraceID-correlated ReplyEnvelope onto QueueWebReply.
func Reply[Resp any](b *Bus, traceID string, status int, data Resp, errMsg string) error {
	var raw json.RawMessage
	if errMsg == "" {
		enc, err := json.Marshal(data)
		if err != nil {
			return err
		}
		raw = enc
	}
	_, err := Publish(b, WithTrace(context.Background(), traceID), EventReply, QueueWebReply, ReplyEnvelope{
		Status: status,
		Error:  errMsg,
		Data:   raw,
	})
	return err
}
