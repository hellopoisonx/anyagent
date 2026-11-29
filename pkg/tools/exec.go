package tools

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/resource"
)

// EventCompleted is published when an asynchronous tool invocation
// finishes; ctxmgr subscribes to it to fold the outcome into the chain.
const EventCompleted bus.Type = "tools.completed"

// Completed is the payload of the EventCompleted event: the outcome of
// one asynchronous tool invocation, correlated to the model's tool_call
// via CallID and to the placeholder ToolResult via InvocationID.
type Completed struct {
	InvocationID string `json:"invocationID"`
	CallID       string `json:"callID"`
	Name         string `json:"name"`
	Output       string `json:"output"` // tool output, or the error text when Failed
	Failed       bool   `json:"failed"`
}

// Message projects the payload onto its conversation history item: a
// notification message — role notification agent-side, rendered as a user
// message on the wire (see ai.RoleNotification). The content is the
// structured async-result envelope: one header line naming the invocation
// (plus " failed" on error) followed by the raw tool output, so the model
// can correlate it with the placeholder tool result it already saw.
func (c Completed) Message() ai.Message {
	head := fmt.Sprintf("async tool result arrived: %s (invocation %s)", c.Name, c.InvocationID)
	if c.Failed {
		head += " failed"
	}
	return ai.Message{
		Role:    ai.RoleNotification,
		Content: head + "\n" + c.Output,
	}
}

// Executor dispatches model tool calls against the registry. Every call
// yields an ai.ToolResult: synchronously from the tool itself, or — when
// the call sets the AsyncParam argument — a placeholder carrying the
// invocation ID while the tool runs in the background and its outcome is
// published as an EventCompleted event. Safe for concurrent use.
type Executor struct {
	b        *bus.Bus
	tenantID string
	agentID  string

	mu         sync.Mutex
	mode       ApprovalMode
	pending    map[string]*pendingApproval
	remembered map[string]bool
}

// NewExecutor creates an executor publishing completion events for
// agentID on the tenant bus b. tenantID scopes visible tools to
// preinstalled tools plus those owned by tenantID (empty means
// preinstalled tools only). A nil bus or empty agentID is a programming
// error and panics.
func NewExecutor(b *bus.Bus, tenantID, agentID string) *Executor {
	if b == nil || agentID == "" {
		panic("tools: NewExecutor: bus must be non-nil and agentID non-empty")
	}
	return &Executor{
		b:          b,
		tenantID:   tenantID,
		agentID:    agentID,
		mode:       ApprovalYolo,
		pending:    map[string]*pendingApproval{},
		remembered: map[string]bool{},
	}
}

// Run dispatches one model tool call and always returns the ToolResult
// to feed back to the model — validation and execution failures are
// reported in the output text, since every tool_call requires a matching
// tool_result.
func (e *Executor) Run(ctx context.Context, call ai.ToolCall) ai.ToolResult {
	fail := func(err error) ai.ToolResult {
		return ai.ToolResult{CallID: call.CallID, Output: "error: " + err.Error()}
	}
	ent, ok := lookupEntry(e.tenantID, call.Name)
	if !ok {
		return fail(fmt.Errorf("tools: unknown tool %q", call.Name))
	}
	if !ent.def.Enabled {
		return fail(fmt.Errorf("tools: tool %q is disabled", call.Name))
	}
	raw := strings.TrimSpace(call.Arguments)
	if raw == "" {
		raw = "{}"
	}
	var args map[string]any
	if err := json.Unmarshal([]byte(raw), &args); err != nil {
		return fail(fmt.Errorf("tools: %s: malformed arguments: %w", call.Name, err))
	}
	if err := ent.schema.Validate(args); err != nil {
		return fail(fmt.Errorf("tools: %s: invalid arguments: %w", call.Name, err))
	}
	async, _ := args[AsyncParam].(bool)
	delete(args, AsyncParam)
	toolArgs, err := json.Marshal(args)
	if err != nil {
		return fail(fmt.Errorf("tools: %s: re-encode arguments: %w", call.Name, err))
	}
	if err := e.awaitApproval(ctx, call, ent.perm); err != nil {
		return fail(err)
	}
	toolCtx := resource.WithAgentID(bus.WithBus(ctx, e.b), e.agentID)
	if !async {
		out, err := ent.tool.Execute(toolCtx, string(toolArgs))
		if err != nil {
			return fail(err)
		}
		return ai.ToolResult{CallID: call.CallID, Output: truncateOutput(call.CallID, call.Name, out)}
	}
	id := newInvocationID()
	StoreManifest(Manifest{
		ID:           id,
		CallID:       call.CallID,
		InvocationID: id,
		Tool:         call.Name,
		Status:       ManifestRunning,
	})
	go e.run(id, call, ent.tool, string(toolArgs), ctx)
	return ai.ToolResult{
		CallID: call.CallID,
		Output: AsyncPlaceholderOutput(id),
	}
}

func (e *Executor) run(invocationID string, call ai.ToolCall, t Tool, args string, parentCtx context.Context) {
	bgCtx := resource.WithAgentID(bus.WithBus(context.WithoutCancel(parentCtx), e.b), e.agentID)
	out, err := t.Execute(bgCtx, args)
	c := Completed{InvocationID: invocationID, CallID: call.CallID, Name: call.Name, Output: out}
	status := ManifestCompleted
	if err != nil {
		c.Failed = true
		c.Output = err.Error()
		status = ManifestFailed
	}
	rawOut := c.Output
	StoreManifest(Manifest{
		ID:           invocationID,
		CallID:       call.CallID,
		InvocationID: invocationID,
		Tool:         call.Name,
		Status:       status,
		TotalBytes:   len(rawOut),
		Truncated:    len(rawOut) > OutputViewLimit,
		Output:       rawOut,
	})
	c.Output = truncateOutput(call.CallID, call.Name, rawOut)
	if _, err := bus.Publish(e.b, context.Background(), EventCompleted, e.agentID, c); err != nil {
		logs.Error("tools: completion event not published",
			zap.String("agent", e.agentID), zap.String("invocation", invocationID), zap.Error(err))
	}
}

// AsyncPlaceholderOutput is the ToolResult output returned immediately for
// an asynchronous invocation; the outcome arrives later as a notification
// message. AsyncPlaceholderInvocation parses it back, so the placeholder
// format has exactly one producer and one consumer.
func AsyncPlaceholderOutput(invocationID string) string {
	return fmt.Sprintf("async invocation %s accepted; the result will arrive as a notification message", invocationID)
}

// AsyncPlaceholderInvocation reports whether out is an async placeholder
// and extracts its invocation ID.
func AsyncPlaceholderInvocation(out string) (string, bool) {
	const prefix = "async invocation "
	const suffix = " accepted; the result will arrive as a notification message"
	if !strings.HasPrefix(out, prefix) || !strings.HasSuffix(out, suffix) {
		return "", false
	}
	id := strings.TrimSuffix(strings.TrimPrefix(out, prefix), suffix)
	if id == "" || strings.ContainsAny(id, " \n") {
		return "", false
	}
	return id, true
}

// newInvocationID returns 8 random bytes as an "inv_"-prefixed hex ID.
// crypto/rand does not fail on supported platforms; the time-based
// fallback keeps IDs unique regardless.
func newInvocationID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		binary.BigEndian.PutUint64(b[:], uint64(time.Now().UnixNano()))
	}
	return "inv_" + hex.EncodeToString(b[:])
}
