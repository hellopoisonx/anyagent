package loop

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"anyagent/pkg/agent"
	"anyagent/pkg/agent/prompts"
	"anyagent/pkg/agent/skills"
	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr"
	"anyagent/pkg/logs"
	"anyagent/pkg/tools"
)

// DefaultMaxTurns bounds one user submission: turns without a terminal
// answer (model keeps calling tools) stop here.
const DefaultMaxTurns = 8

type Kind string

const (
	KindTurn             Kind = "turn"
	KindText             Kind = "text"
	KindReasoning        Kind = "reasoning"
	KindToolCall         Kind = "tool_call"
	KindApprovalRequired Kind = "approval_required"
	KindApprovalResolved Kind = "approval_resolved"
	KindToolResult       Kind = "tool_result"
	KindDone             Kind = "done"
	KindError            Kind = "error"
)

type Event struct {
	Type       Kind             `json:"type"`
	Turn       int              `json:"turn,omitempty"`
	Delta      string           `json:"delta,omitempty"`
	CallID     string           `json:"callID,omitempty"`
	Name       string           `json:"name,omitempty"`
	Arguments  string           `json:"arguments,omitempty"`
	Permission tools.Permission `json:"permission,omitempty"`
	Approved   *bool            `json:"approved,omitempty"`
	Remember   bool             `json:"remember,omitempty"`
	Output     string           `json:"output,omitempty"`
}

// Options configures one Loop. TenantID and AgentID default to "default"
// and a generated "agt-<hex>"; MaxTurns defaults to DefaultMaxTurns.
type Options struct {
	TenantID string
	AgentID  string
	// Adapter and Model locate the generation (required).
	Adapter ai.AdapterID
	Model   string
	APIKey  string
	BaseURL string
	Effort  ai.Effort
	Role    string
	Style   string
	// Workspace is the project root to scan for .agents/ skills and
	// guidance; empty skips the scan and no skills event is emitted.
	Workspace string
	MaxTurns  int
	// ApprovalMode governs tool approval gating; empty defaults to tools.ApprovalYolo.
	ApprovalMode tools.ApprovalMode
}

// Loop is one agent session's execution cycle. Create with New; Run is
// serial by design (one submission at a time) — callers enforce exclusion.
type Loop struct {
	ctx     *agent.Context
	track   *ctxmgr.Track
	exec    *tools.Executor
	bus     *bus.Bus
	mu      sync.RWMutex
	opts    Options
	metrics loopMetrics
}

func New(b *bus.Bus, opts Options) (*Loop, error) {
	if b == nil {
		return nil, fmt.Errorf("loop: New: bus must be non-nil")
	}
	if opts.Adapter == "" || opts.Model == "" {
		return nil, fmt.Errorf("loop: New: adapter and model are required")
	}
	if opts.TenantID == "" {
		opts.TenantID = "default"
	}
	if opts.AgentID == "" {
		opts.AgentID = "agt-" + bus.NewHexID(8)
	}
	if opts.MaxTurns <= 0 {
		opts.MaxTurns = DefaultMaxTurns
	}

	mode, err := tools.ParseApprovalMode(string(opts.ApprovalMode))
	if err != nil {
		return nil, fmt.Errorf("loop: New: %w", err)
	}
	opts.ApprovalMode = mode
	ctx := agent.New(b, opts.TenantID, opts.AgentID)
	base, err := prompts.Base(opts.Role, opts.Style)
	if err != nil {
		return nil, fmt.Errorf("loop: compose instructions: %w", err)
	}
	ctx.SetModel(agent.ModelState{
		Adapter:      opts.Adapter,
		Model:        opts.Model,
		Instructions: base,
	})

	track, err := ctxmgr.NewTrack(b, ctx.ID)
	if err != nil {
		return nil, fmt.Errorf("loop: create context track: %w", err)
	}
	l := &Loop{
		ctx:     ctx,
		track:   track,
		exec:    tools.NewExecutor(b, ctx.TenantID, ctx.ID),
		bus:     b,
		opts:    opts,
		metrics: newLoopMetrics(),
	}
	if opts.Workspace != "" {
		l.exec.SetWorkspace(opts.Workspace)
	}
	if err := l.exec.SetApprovalMode(mode); err != nil {
		l.Close()
		return nil, fmt.Errorf("loop: New: %w", err)
	}

	seedCtx := bus.WithCorrelationID(context.Background(), ctx.CorrelationID)
	if err := ctx.EmitInstructions(seedCtx, base); err != nil {
		l.Close()
		return nil, fmt.Errorf("loop: seed instructions: %w", err)
	}
	l.track.ExecContext(seedCtx, ctxmgr.SystemOp(base))
	if opts.Workspace != "" {
		set, err := skills.Scan(filepath.Join(opts.Workspace, skills.DefaultDir))
		if err != nil {
			l.Close()
			return nil, fmt.Errorf("loop: scan skills: %w", err)
		}
		project, err := prompts.Project(set)
		if err != nil {
			l.Close()
			return nil, fmt.Errorf("loop: render project section: %w", err)
		}
		if project != "" {
			if err := ctx.EmitSkills(seedCtx, project); err != nil {
				l.Close()
				return nil, fmt.Errorf("loop: seed skills: %w", err)
			}
			l.track.ExecContext(seedCtx, ctxmgr.SkillsOp(project))
		}
	}
	return l, nil
}

// Close cancels pending tool approvals, drops session tool manifests, and
// unsubscribes the context track from the tenant bus. Safe to call multiple
// times.
func (l *Loop) Close() {
	if l.exec != nil {
		l.exec.CancelApprovals("session closed")
		l.exec.Close()
	}
	if l.track != nil {
		l.track.Close()
	}
}

func (l *Loop) ID() string { return l.ctx.ID }

func (l *Loop) MaxTurns() int { return l.opts.MaxTurns }

func (l *Loop) Context() *agent.Context { return l.ctx }

func (l *Loop) History() []ai.Input { return l.track.Inputs() }

func (l *Loop) Executor() *tools.Executor { return l.exec }

// Run executes one full cycle for input: fold the user message into the
// chain, then turn on turn — assemble, stream, execute tools — until the
// first tool-free turn ends the cycle, extended by one turn per batch of
// asynchronous tool outcomes that arrive behind a closing assistant
// message (PendingNotifications). Deltas and tool activity go to emit
// (nil is allowed); the terminal KindDone event carries the final answer.
// The first error aborts the cycle. Run is not safe for concurrent use.
func (l *Loop) Run(ctx context.Context, input string, emit func(Event)) (runErr error) {
	if input == "" {
		return fmt.Errorf("loop: Run: empty input")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if bus.CorrelationIDFrom(ctx) == "" {
		ctx = bus.WithCorrelationID(ctx, l.ctx.CorrelationID)
	}

	ctx, finishTelemetry := l.startRunTelemetry(ctx)
	turnsExecuted := 0
	defer func() { finishTelemetry(turnsExecuted, runErr) }()

	notify := func(e Event) {
		if emit != nil {
			emit(e)
		}
	}
	if err := l.ctx.EmitUserInput(ctx, input); err != nil {
		return fmt.Errorf("loop: publish user input: %w", err)
	}
	l.track.ExecContext(ctx, ctxmgr.UserOp(input))

	for turn := 1; turn <= l.opts.MaxTurns; turn++ {
		turnsExecuted = turn
		done, err := l.runTurn(ctx, turn, notify)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
	}
	return fmt.Errorf("loop: turn budget exhausted after %d turns", l.opts.MaxTurns)
}

func (l *Loop) runTurn(ctx context.Context, turn int, notify func(Event)) (done bool, turnErr error) {
	turnCtx, turnSpan := otel.Tracer("anyagent/loop").Start(ctx, "agent.turn",
		trace.WithAttributes(
			attribute.Int("anyagent.turn", turn),
			attribute.String("anyagent.agent_id", l.ctx.ID),
		),
	)
	turnCtx = logs.WithContextAttrs(turnCtx, otellog.Int("anyagent.turn", turn))
	defer func() {
		if turnErr != nil {
			turnSpan.RecordError(turnErr)
			turnSpan.SetStatus(codes.Error, turnErr.Error())
		}
		turnSpan.End()
	}()

	notify(Event{Type: KindTurn, Turn: turn})
	if err := l.injectStatus(turnCtx, turn); err != nil {
		return false, fmt.Errorf("loop: turn %d: inject status: %w", turn, err)
	}
	inputs, err := l.assemble(turnCtx)
	if err != nil {
		return false, fmt.Errorf("loop: turn %d: assemble context: %w", turn, err)
	}
	l.emitRawContext(turnCtx, turn, inputs)

	out, err := l.streamTurn(turnCtx, turn, inputs, notify)
	if err != nil {
		return false, err
	}

	var calls []ai.ToolCall
	for _, item := range out.Outputs {
		l.track.ExecContext(turnCtx, ctxmgr.ModelOp(item))
		if call, ok := item.(ai.ToolCall); ok {
			calls = append(calls, call)
		}
	}
	if len(calls) == 0 {
		if out.Text != "" {
			l.track.ExecContext(turnCtx, ctxmgr.ModelOp(ai.Message{Role: ai.RoleAssistant, Content: out.Text}))
		}
		if l.track.PendingNotifications() > 0 {
			return false, nil
		}
		notify(Event{Type: KindDone, Turn: turn, Output: out.Text})
		return true, nil
	}
	if err := l.executeToolCalls(turnCtx, turn, calls, notify); err != nil {
		return false, err
	}
	if turn < l.opts.MaxTurns {
		if err := l.injectRemain(turnCtx, turn); err != nil {
			return false, fmt.Errorf("loop: turn %d: inject remaining turns: %w", turn, err)
		}
	}
	return false, nil
}

func (l *Loop) executeToolCalls(ctx context.Context, turn int, calls []ai.ToolCall, notify func(Event)) error {
	observer := tools.ApprovalObserver{
		OnRequested: func(req tools.ApprovalRequest) {
			notify(Event{
				Type:       KindApprovalRequired,
				Turn:       turn,
				CallID:     req.CallID,
				Name:       req.Name,
				Arguments:  req.Arguments,
				Permission: req.Permission,
			})
		},
		OnResolved: func(res tools.ApprovalResolution) {
			approved := res.Approved
			notify(Event{
				Type:     KindApprovalResolved,
				Turn:     turn,
				CallID:   res.CallID,
				Name:     res.Name,
				Approved: &approved,
				Remember: res.Remember,
			})
		},
	}
	toolCtx := tools.WithApprovalObserver(ctx, observer)

	for _, call := range calls {
		notify(Event{Type: KindToolCall, Turn: turn, CallID: call.CallID, Name: call.Name, Arguments: call.Arguments})
		if err := l.ctx.EmitToolCall(ctx, call.CallID, call.Name, call.Arguments); err != nil {
			return fmt.Errorf("loop: turn %d: publish tool call: %w", turn, err)
		}
		res := l.exec.Run(toolCtx, call)
		l.track.ExecContext(ctx, ctxmgr.ToolResultOp(res.Result, res.AsyncInvocationID))
		notify(Event{Type: KindToolResult, Turn: turn, CallID: call.CallID, Name: call.Name, Output: res.Result.Output})
	}
	return nil
}

func (l *Loop) streamTurn(ctx context.Context, turn int, inputs []ai.Input, notify func(Event)) (ai.Result, error) {
	start := time.Now()
	ctx, span := otel.Tracer("anyagent/loop").Start(ctx, "chat "+l.opts.Model,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(
			attribute.String("anyagent.tenant_id", l.ctx.TenantID),
			attribute.String("gen_ai.operation.name", "chat"),
			attribute.String("gen_ai.system", string(l.opts.Adapter)),
			attribute.String("gen_ai.request.model", l.opts.Model),
			attribute.Int("anyagent.turn", turn),
			attribute.Int("anyagent.context.inputs", len(inputs)),
		),
	)
	recordDuration := func(err error) {
		status := "ok"
		if err != nil {
			status = "error"
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		span.End()
		l.metrics.llmDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(
			attribute.String("anyagent.tenant_id", l.ctx.TenantID),
			attribute.String("gen_ai.operation.name", "chat"),
			attribute.String("gen_ai.system", string(l.opts.Adapter)),
			attribute.String("gen_ai.request.model", l.opts.Model),
			attribute.String("status", status),
		))
	}

	stream, err := ai.GenerateStream(ctx, ai.Request{
		Adapter: l.opts.Adapter,
		Model:   l.opts.Model,
		Tools:   tools.DefinitionsForTenant(l.ctx.TenantID),
		APIKey:  l.opts.APIKey,
		BaseURL: l.opts.BaseURL,
		Effort:  l.opts.Effort,
		Inputs:  inputs,
	})
	if err != nil {
		err = fmt.Errorf("loop: turn %d: model request: %w", turn, err)
		recordDuration(err)
		return ai.Result{}, err
	}
	defer stream.Close()

	var textBytes, reasoningBytes int
	for stream.Next() {
		ev := stream.Event()
		switch ev.Kind {
		case ai.EventText:
			textBytes += len(ev.Delta)
			notify(Event{Type: KindText, Turn: turn, Delta: ev.Delta})
		case ai.EventReasoning:
			reasoningBytes += len(ev.Delta)
			notify(Event{Type: KindReasoning, Turn: turn, Delta: ev.Delta})
		default:
			continue
		}
		if err := l.ctx.EmitModelDelta(ctx, ev.Kind, ev.Delta); err != nil {
			err = fmt.Errorf("loop: turn %d: publish model delta: %w", turn, err)
			recordDuration(err)
			return ai.Result{}, err
		}
	}
	if err := stream.Err(); err != nil {
		err = fmt.Errorf("loop: turn %d: stream: %w", turn, err)
		recordDuration(err)
		return ai.Result{}, err
	}
	out := stream.Result()
	toolCalls := 0
	for _, item := range out.Outputs {
		if _, ok := item.(ai.ToolCall); ok {
			toolCalls++
		}
	}
	span.SetAttributes(
		attribute.Int("anyagent.response.text_bytes", textBytes),
		attribute.Int("anyagent.response.reasoning_bytes", reasoningBytes),
		attribute.Int("anyagent.response.tool_calls", toolCalls),
	)
	recordDuration(nil)
	return out, nil
}

func (l *Loop) injectStatus(ctx context.Context, turn int) error {
	cwd, err := os.Getwd()
	if err != nil {
		cwd = "unknown"
	}
	project := l.opts.Workspace
	if project == "" {
		project = cwd
	}
	reminder, err := prompts.Dynamic("status_reminder", map[string]any{
		"CurrentStructuredTime":   time.Now().UTC().Format(time.RFC3339),
		"CurrentWorkingDirectory": cwd,
		"CurrentProjectDirectory": project,
		"Turn":                    turn,
		"PendingAsyncToolCallIDs": l.track.PendingInvocationIDs(),
	})
	if err != nil {
		return err
	}
	l.track.ExecContext(ctx, ctxmgr.InjectOp(func(*ctxmgr.Checkpoint) ai.Input {
		return ai.Message{Role: ai.RoleSystem, Content: reminder}
	}))
	return nil
}

func (l *Loop) injectRemain(ctx context.Context, turn int) error {
	remaining, err := prompts.Dynamic("remain_tool_call_turn", map[string]int{
		"Remaining": l.opts.MaxTurns - turn,
	})
	if err != nil {
		return err
	}
	l.track.ExecContext(ctx, ctxmgr.InjectOp(func(*ctxmgr.Checkpoint) ai.Input {
		return ai.Message{Role: ai.RoleSystem, Content: remaining}
	}))
	return nil
}

func (l *Loop) assemble(ctx context.Context) ([]ai.Input, error) {
	_, span := otel.Tracer("anyagent/loop").Start(ctx, "ctxmgr.assemble",
		trace.WithAttributes(attribute.String("anyagent.agent_id", l.ctx.ID)),
	)
	defer span.End()

	if err := ctx.Err(); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return nil, err
	}
	inputs := l.track.Visible()
	span.SetAttributes(attribute.Int("anyagent.context.inputs", len(inputs)))
	return inputs, nil
}
