package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/resource"
)

// EventCompleted is published when an asynchronous tool invocation
// finishes; ctxmgr subscribes to it to fold the outcome into the chain.
const EventCompleted bus.Type = "tools.completed"

type Completed struct {
	InvocationID string `json:"invocationID"`
	CallID       string `json:"callID"`
	Name         string `json:"name"`
	Output       string `json:"output"` // tool output, or the error text when Failed
	Failed       bool   `json:"failed"`
}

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

// RunResult is the structured outcome of Executor.Run. For synchronous calls
// AsyncInvocationID is empty; for asynchronous calls it carries the spawned
// invocation ID so callers never need to parse Result.Output.
type RunResult struct {
	Result            ai.ToolResult
	AsyncInvocationID string
}

// IsAsync reports whether the tool call was dispatched asynchronously.
func (r RunResult) IsAsync() bool {
	return r.AsyncInvocationID != ""
}

// Executor dispatches model tool calls against the registry. Every call
// yields a RunResult carrying the ai.ToolResult: synchronously from the tool
// itself, or — when the call sets the AsyncParam argument — a placeholder and
// structured AsyncInvocationID while the tool runs in the background and its
// outcome is published as an EventCompleted event. Safe for concurrent use.
type Executor struct {
	b            *bus.Bus
	tenantID     string
	agentID      string
	callsCounter metric.Int64Counter
	callDuration metric.Float64Histogram
	closeOnce    sync.Once

	mu         sync.Mutex
	workspace  string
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
	meter := otel.Meter("anyagent/tools")
	callsCounter, _ := meter.Int64Counter("anyagent.tool.calls", metric.WithDescription("Total tool executions"))
	callDuration, _ := meter.Float64Histogram("anyagent.tool.duration", metric.WithUnit("s"), metric.WithDescription("Tool execution duration"))
	return &Executor{
		b:            b,
		tenantID:     tenantID,
		agentID:      agentID,
		callsCounter: callsCounter,
		callDuration: callDuration,
		mode:         ApprovalYolo,
		pending:      map[string]*pendingApproval{},
		remembered:   map[string]bool{},
	}
}

// Close discards manifests stored for this executor's session. Idempotent.
func (e *Executor) Close() error {
	e.closeOnce.Do(func() {
		DeleteSessionManifests(e.b, e.agentID)
	})
	return nil
}

// SetWorkspace configures the default workspace directory attached to tool
// execution scopes. Safe for concurrent use.
func (e *Executor) SetWorkspace(dir string) {
	e.mu.Lock()
	e.workspace = dir
	e.mu.Unlock()
}

func (e *Executor) toolContext(ctx context.Context) context.Context {
	e.mu.Lock()
	ws := e.workspace
	e.mu.Unlock()
	if ws == "" {
		ws = resource.WorkspaceFrom(ctx)
	}
	return resource.WithScope(ctx, resource.Scope{
		TenantID:  e.tenantID,
		AgentID:   e.agentID,
		Workspace: ws,
		Bus:       e.b,
	})
}

// Run dispatches one model tool call and always returns a RunResult whose
// Result feeds back to the model — validation and execution failures are
// reported in the output text, since every tool_call requires a matching
// tool_result.
func (e *Executor) Run(ctx context.Context, call ai.ToolCall) RunResult {
	start := time.Now()
	ctx, span := otel.Tracer("anyagent/tools").Start(ctx, "execute_tool "+call.Name,
		trace.WithAttributes(
			attribute.String("gen_ai.operation.name", "execute_tool"),
			attribute.String("gen_ai.tool.name", call.Name),
			attribute.String("gen_ai.tool.call.id", call.CallID),
			attribute.String("anyagent.tenant_id", e.tenantID),
			attribute.String("anyagent.agent_id", e.agentID),
		),
	)
	async := false
	status := "ok"
	defer func() {
		span.SetAttributes(attribute.Bool("anyagent.tool.async", async))
		span.End()
		attrs := metric.WithAttributes(
			attribute.String("anyagent.tenant_id", e.tenantID),
			attribute.String("gen_ai.tool.name", call.Name),
			attribute.Bool("anyagent.tool.async", async),
			attribute.String("status", status),
		)
		e.callsCounter.Add(ctx, 1, attrs)
		e.callDuration.Record(ctx, time.Since(start).Seconds(), attrs)
	}()

	fail := func(err error) RunResult {
		status = "error"
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return RunResult{Result: ai.ToolResult{CallID: call.CallID, Output: "error: " + err.Error()}}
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
	async, _ = args[AsyncParam].(bool)
	delete(args, AsyncParam)
	toolArgs, err := json.Marshal(args)
	if err != nil {
		return fail(fmt.Errorf("tools: %s: re-encode arguments: %w", call.Name, err))
	}
	if err := e.awaitApproval(ctx, call, ent.perm); err != nil {
		return fail(err)
	}
	toolCtx := e.toolContext(ctx)
	if !async {
		out, err := ent.tool.Execute(toolCtx, string(toolArgs))
		if err != nil {
			e.emitRawToolPayload(ctx, rawToolPayload{
				CallID:    call.CallID,
				Tool:      call.Name,
				Arguments: string(toolArgs),
				Output:    err.Error(),
				Failed:    true,
			})
			return fail(err)
		}
		span.SetAttributes(attribute.Int("anyagent.tool.output_bytes", len(out)))
		e.emitRawToolPayload(ctx, rawToolPayload{
			CallID:    call.CallID,
			Tool:      call.Name,
			Arguments: string(toolArgs),
			Output:    out,
		})
		return RunResult{Result: ai.ToolResult{CallID: call.CallID, Output: truncateOutput(toolCtx, call.CallID, call.Name, out)}}
	}
	id := newInvocationID()
	span.SetAttributes(attribute.String("anyagent.tool.invocation_id", id))
	StoreManifestContext(toolCtx, Manifest{
		ID:           id,
		CallID:       call.CallID,
		InvocationID: id,
		Tool:         call.Name,
		Status:       ManifestRunning,
	})
	go e.runAsync(id, call, ent.tool, string(toolArgs), toolCtx)
	return RunResult{
		Result: ai.ToolResult{
			CallID: call.CallID,
			Output: AsyncPlaceholderOutput(id),
		},
		AsyncInvocationID: id,
	}
}

func (e *Executor) runAsync(invocationID string, call ai.ToolCall, t Tool, args string, parentCtx context.Context) {
	bgCtx := context.WithoutCancel(parentCtx)
	bgCtx, span := otel.Tracer("anyagent/tools").Start(bgCtx, "execute_tool.async "+call.Name,
		trace.WithAttributes(
			attribute.String("gen_ai.operation.name", "execute_tool"),
			attribute.String("gen_ai.tool.name", call.Name),
			attribute.String("gen_ai.tool.call.id", call.CallID),
			attribute.String("anyagent.tool.invocation_id", invocationID),
			attribute.String("anyagent.tenant_id", e.tenantID),
			attribute.String("anyagent.agent_id", e.agentID),
		),
	)
	defer span.End()

	out, err := t.Execute(bgCtx, args)
	c := Completed{InvocationID: invocationID, CallID: call.CallID, Name: call.Name, Output: out}
	status := ManifestCompleted
	if err != nil {
		c.Failed = true
		c.Output = err.Error()
		status = ManifestFailed
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	rawOut := c.Output
	span.SetAttributes(attribute.Int("anyagent.tool.output_bytes", len(rawOut)))
	e.emitRawToolPayload(bgCtx, rawToolPayload{
		CallID:       call.CallID,
		InvocationID: invocationID,
		Tool:         call.Name,
		Arguments:    args,
		Output:       rawOut,
		Async:        true,
		Failed:       c.Failed,
	})
	StoreManifestContext(bgCtx, Manifest{
		ID:           invocationID,
		CallID:       call.CallID,
		InvocationID: invocationID,
		Tool:         call.Name,
		Status:       status,
		TotalBytes:   len(rawOut),
		Truncated:    len(rawOut) > OutputViewLimit,
		Output:       rawOut,
	})
	c.Output = truncateOutput(bgCtx, call.CallID, call.Name, rawOut)
	if _, err := bus.Publish(bgCtx, e.b, EventCompleted, e.agentID, c); err != nil {
		logs.Error("tools: completion event not published",
			logs.TraceField(bgCtx), zap.String("agent", e.agentID), zap.String("invocation", invocationID), zap.Error(err))
	}
}

func AsyncPlaceholderOutput(invocationID string) string {
	return fmt.Sprintf("async invocation %s accepted; the result will arrive as a notification message", invocationID)
}

type rawToolPayload struct {
	CallID       string
	InvocationID string
	Tool         string
	Arguments    string
	Output       string
	Async        bool
	Failed       bool
}

func (e *Executor) emitRawToolPayload(ctx context.Context, p rawToolPayload) {
	sev := otellog.SeverityInfo
	if p.Failed {
		sev = otellog.SeverityWarn
	}
	if !logs.OTelEnabled(ctx, sev) {
		return
	}
	raw, err := json.Marshal(struct {
		TenantID     string `json:"tenant_id"`
		AgentID      string `json:"agent_id"`
		CallID       string `json:"call_id"`
		InvocationID string `json:"invocation_id,omitempty"`
		Tool         string `json:"tool"`
		Async        bool   `json:"async"`
		Failed       bool   `json:"failed"`
		Arguments    string `json:"arguments"`
		Output       string `json:"output"`
	}{
		TenantID:     e.tenantID,
		AgentID:      e.agentID,
		CallID:       p.CallID,
		InvocationID: p.InvocationID,
		Tool:         p.Tool,
		Async:        p.Async,
		Failed:       p.Failed,
		Arguments:    p.Arguments,
		Output:       p.Output,
	})
	if err != nil {
		return
	}
	logs.EmitPayload(ctx, sev, "anyagent.tool.execution", raw,
		otellog.String("anyagent.log_kind", "raw_tool_payload"),
		otellog.String("anyagent.tenant_id", e.tenantID),
		otellog.String("anyagent.agent_id", e.agentID),
		otellog.String("gen_ai.tool.name", p.Tool),
		otellog.String("gen_ai.tool.call.id", p.CallID),
		otellog.Bool("anyagent.tool.async", p.Async),
		otellog.Bool("anyagent.tool.failed", p.Failed),
	)
}

func newInvocationID() string {
	return "inv_" + bus.NewHexID(8)
}
