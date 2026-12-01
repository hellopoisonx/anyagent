// Package loop drives the agent execution cycle: user input in, final
// answer out. One Loop owns one agent session: an agent.Context (state and
// bus gateway), a ctxmgr.Track (checkpoint chain, built from the bus
// events the loop and the tools executor publish) and a tools.Executor
// (model tool-call dispatch).
//
// Cycle, per user submission: EmitUserInput folds the message into the
// chain (bus FIFO ordering), then the loop enters turn 1..MaxTurns: a
// ctxmgr.assemble query snapshots the LLM-visible window — queued behind
// the user-input event on the same serial bus queue, so the snapshot is
// guaranteed to include it — ai.GenerateStream runs the model with the
// registered tool definitions, deltas go to the observer, the turn's
// tool results fold back into the chain, and any tool calls loop into the
// next turn. The cycle ends on the first tool-free turn, except when
// asynchronous tool outcomes are still waiting to reach the model: they
// land behind the turn's closing assistant message and drive further
// turns until answered.
//
// New is the composition root for one session: it seeds the chain with the
// composed instructions and the project section (prompts.Base, skills scan)
// before the first run. Adapters and meta tools register via blank imports
// in the binary's main package; the loop stays transport-agnostic.
package loop

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"anyagent/pkg/agent"
	"anyagent/pkg/agent/prompts"
	"anyagent/pkg/agent/skills"
	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr"
	"anyagent/pkg/resource"
	"anyagent/pkg/tools"
)

// DefaultMaxTurns bounds one user submission: turns without a terminal
// answer (model keeps calling tools) stop here.
const DefaultMaxTurns = 8

// Kind discriminates observer events.
type Kind string

const (
	// KindTurn marks the start of one model turn.
	KindTurn Kind = "turn"
	// KindText carries an assistant output_text delta.
	KindText Kind = "text"
	// KindReasoning carries a reasoning delta.
	KindReasoning Kind = "reasoning"
	// KindToolCall announces a model tool call before execution.
	KindToolCall Kind = "tool_call"
	// KindApprovalRequired announces that a tool call is paused awaiting approval.
	KindApprovalRequired Kind = "approval_required"
	// KindApprovalResolved announces the verdict for a pending tool approval.
	KindApprovalResolved Kind = "approval_resolved"
	// KindToolResult carries a synchronous tool result.
	KindToolResult Kind = "tool_result"
	// KindDone carries the final answer text and ends the cycle.
	KindDone Kind = "done"
)

// Event is one observer notification. JSON-tagged for direct SSE
// forwarding; zero-valued fields are omitted.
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
	// APIKey/BaseURL/Effort are per-request ai.Request overrides.
	APIKey  string
	BaseURL string
	Effort  ai.Effort
	// Role/Style feed prompts.Base's user-level section; both optional.
	Role  string
	Style string
	// Workspace is the project root to scan for .agents/ skills and
	// guidance; empty skips the scan and no skills event is emitted.
	Workspace string
	// MaxTurns bounds the tool loop per submission; 0 applies the default.
	MaxTurns int
	// ApprovalMode governs tool approval gating; empty defaults to tools.ApprovalYolo.
	ApprovalMode tools.ApprovalMode
}

// Loop is one agent session's execution cycle. Create with New; Run is
// serial by design (one submission at a time) — callers enforce exclusion.
type Loop struct {
	ctx   *agent.Context
	track *ctxmgr.Track
	exec  *tools.Executor
	bus   *bus.Bus
	opts  Options
}

// New wires one session: agent context, checkpoint track and tool executor
// on the tenant bus, then seeds the chain with the instructions and project
// events. Adapter registration is the binary's job (blank import); an
// unregistered adapter surfaces at the first model request.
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
		opts.AgentID = "agt-" + newID()
	}
	if opts.MaxTurns <= 0 {
		opts.MaxTurns = DefaultMaxTurns
	}

	mode, err := tools.ParseApprovalMode(string(opts.ApprovalMode))
	if err != nil {
		return nil, fmt.Errorf("loop: New: %w", err)
	}
	opts.ApprovalMode = mode
	ctx := agent.New(opts.TenantID, opts.AgentID, b)
	base, err := prompts.Base(opts.Role, opts.Style)
	if err != nil {
		return nil, fmt.Errorf("loop: compose instructions: %w", err)
	}
	ctx.Model.Adapter = string(opts.Adapter)
	ctx.Model.Model = opts.Model
	ctx.Model.Instructions = base

	l := &Loop{ctx: ctx, bus: b, opts: opts}
	l.track = ctxmgr.NewTrack(b, ctx.ID)
	l.exec = tools.NewExecutor(b, ctx.TenantID, ctx.ID)
	if err := l.exec.SetApprovalMode(mode); err != nil {
		return nil, fmt.Errorf("loop: New: %w", err)
	}

	// Seed the chain before the first run: the track subscribes in its
	// constructor, so these events are guaranteed delivery; the bus FIFO
	// orders them ahead of the first run's user input.
	if err := ctx.EmitInstructions(context.Background(), base); err != nil {
		return nil, fmt.Errorf("loop: seed instructions: %w", err)
	}
	if opts.Workspace != "" {
		set, err := skills.Scan(filepath.Join(opts.Workspace, skills.DefaultDir))
		if err != nil {
			return nil, fmt.Errorf("loop: scan skills: %w", err)
		}
		project, err := prompts.Project(set)
		if err != nil {
			return nil, fmt.Errorf("loop: render project section: %w", err)
		}
		if project != "" {
			if err := ctx.EmitSkills(context.Background(), project); err != nil {
				return nil, fmt.Errorf("loop: seed skills: %w", err)
			}
		}
	}
	return l, nil
}

// ID returns the agent session ID.
func (l *Loop) ID() string { return l.ctx.ID }

// MaxTurns returns the effective per-submission turn budget (the default
// applied when Options.MaxTurns was not set).
func (l *Loop) MaxTurns() int { return l.opts.MaxTurns }

// Context exposes the session state (budget, audit, snapshot).
func (l *Loop) Context() *agent.Context { return l.ctx }

// History returns the full agent-side conversation payloads from base to tip.
func (l *Loop) History() []ai.Input { return l.track.Inputs() }

// ApprovalMode returns the session's active tool approval mode.
func (l *Loop) ApprovalMode() tools.ApprovalMode { return l.exec.ApprovalMode() }

// SetApprovalMode changes the session's active tool approval mode.
func (l *Loop) SetApprovalMode(mode tools.ApprovalMode) error { return l.exec.SetApprovalMode(mode) }

// PendingApprovals lists unsettled tool approval requests for this session.
func (l *Loop) PendingApprovals() []tools.ApprovalRequest { return l.exec.PendingApprovals() }

// RememberedTools returns a snapshot of remembered per-tool approval decisions.
func (l *Loop) RememberedTools() map[string]bool { return l.exec.RememberedTools() }

// ResolveApproval settles a pending tool approval request by callID.
func (l *Loop) ResolveApproval(callID string, dec tools.ApprovalDecision) (tools.ApprovalResolution, error) {
	return l.exec.ResolveApproval(callID, dec)
}

// CancelApprovals denies and unblocks all pending tool approvals on teardown.
func (l *Loop) CancelApprovals(reason string) { l.exec.CancelApprovals(reason) }

// Run executes one full cycle for input: fold the user message into the
// chain, then turn on turn — assemble, stream, execute tools — until the
// first tool-free turn ends the cycle, extended by one turn per batch of
// asynchronous tool outcomes that arrive behind a closing assistant
// message (PendingNotifications). Deltas and tool activity go to emit
// (nil is allowed); the terminal KindDone event carries the final answer.
// The first error aborts the cycle. Run is not safe for concurrent use.
func (l *Loop) Run(ctx context.Context, input string, emit func(Event)) error {
	if input == "" {
		return fmt.Errorf("loop: Run: empty input")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	notify := func(e Event) {
		if emit != nil {
			emit(e)
		}
	}
	if err := l.ctx.EmitUserInput(ctx, input); err != nil {
		return fmt.Errorf("loop: publish user input: %w", err)
	}

	for turn := 1; turn <= l.opts.MaxTurns; turn++ {
		notify(Event{Type: KindTurn, Turn: turn})
		if err := l.injectStatus(turn); err != nil {
			return fmt.Errorf("loop: turn %d: inject status: %w", turn, err)
		}
		inputs, err := l.assemble(ctx)
		if err != nil {
			return fmt.Errorf("loop: turn %d: assemble context: %w", turn, err)
		}

		resp, err := ai.GenerateStream(ctx, ai.Request{
			Adapter: l.opts.Adapter,
			Model:   l.opts.Model,
			Tools:   tools.DefinitionsForTenant(l.ctx.TenantID),
			APIKey:  l.opts.APIKey,
			BaseURL: l.opts.BaseURL,
			Effort:  l.opts.Effort,
			Inputs:  inputs,
		})
		if err != nil {
			return fmt.Errorf("loop: turn %d: model request: %w", turn, err)
		}
		for resp.Next() {
			ev := resp.Event()
			switch ev.Kind {
			case ai.EventText:
				notify(Event{Type: KindText, Turn: turn, Delta: ev.Delta})
			case ai.EventReasoning:
				notify(Event{Type: KindReasoning, Turn: turn, Delta: ev.Delta})
			default:
				continue
			}
			if err := l.ctx.EmitModelDelta(ctx, string(ev.Kind), ev.Delta); err != nil {
				resp.Close()
				return fmt.Errorf("loop: turn %d: publish model delta: %w", turn, err)
			}
		}
		if err := resp.Err(); err != nil {
			resp.Close()
			return fmt.Errorf("loop: turn %d: stream: %w", turn, err)
		}
		out := resp.Response()

		// Fold the turn's non-text outputs into the chain before tools run,
		// so the next assemble replays reasoning + function_call ahead of
		// their results. Any text on a tool turn is ephemeral and dropped.
		for _, item := range out.Outputs {
			l.track.Exec(ctxmgr.ModelOp(item))
		}

		var calls []ai.ToolCall
		for _, item := range out.Outputs {
			if call, ok := item.(ai.ToolCall); ok {
				calls = append(calls, call)
			}
		}
		if len(calls) == 0 {
			if out.Text != "" {
				l.track.Exec(ctxmgr.ModelOp(ai.Message{Role: ai.RoleAssistant, Content: out.Text}))
			}
			// Async tool outcomes land behind the assistant message that
			// just closed the turn (or are still held back). Run another
			// turn — the next assemble delivers them to the model as
			// user-carried notifications — instead of ending the cycle
			// with a result the model never saw.
			if l.track.PendingNotifications() > 0 {
				continue
			}
			notify(Event{Type: KindDone, Turn: turn, Output: out.Text})
			return nil
		}
		for _, call := range calls {
			notify(Event{Type: KindToolCall, Turn: turn, CallID: call.CallID, Name: call.Name, Arguments: call.Arguments})
			if err := l.ctx.EmitToolCall(ctx, call.CallID, call.Name, call.Arguments); err != nil {
				return fmt.Errorf("loop: turn %d: publish tool call: %w", turn, err)
			}
			toolCtx := ctx
			if l.opts.Workspace != "" {
				toolCtx = resource.WithWorkspace(ctx, l.opts.Workspace)
			}
			toolCtx = tools.WithApprovalObserver(toolCtx, tools.ApprovalObserver{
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
			})
			result := l.exec.Run(toolCtx, call)
			l.track.Exec(ctxmgr.ToolResultOp(result))
			notify(Event{Type: KindToolResult, Turn: turn, CallID: call.CallID, Name: call.Name, Output: result.Output})
		}
		// Turn budget reminder, delivered with the next turn's status: the
		// model sees it right after the tool results it produced.
		if turn < l.opts.MaxTurns {
			if err := l.injectRemain(turn); err != nil {
				return fmt.Errorf("loop: turn %d: inject remaining turns: %w", turn, err)
			}
		}
	}
	return fmt.Errorf("loop: turn budget exhausted after %d turns", l.opts.MaxTurns)
}

// injectStatus folds the turn's status reminder into the chain: current
// time, turn number, and the invocation IDs of async tool outcomes still
// held back mid-turn (empty once none are pending). It runs before the
// turn's assemble, so the model reads the freshest state immediately ahead
// of its own request.
func (l *Loop) injectStatus(turn int) error {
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
		"PendingAsyncToolCallIDs": l.track.PendingCallIDs(),
	})
	if err != nil {
		return err
	}
	l.track.Exec(ctxmgr.InjectOp(func(*ctxmgr.Checkpoint) ai.Input {
		return ai.Message{Role: ai.RoleSystem, Content: reminder}
	}))
	return nil
}

// injectRemain folds the turn-budget reminder into the chain after a tool
// turn: Remaining counts the tool-calling turns still available after the
// one that just ran. It is skipped on the final turn — there is no next
// model request to read it.
func (l *Loop) injectRemain(turn int) error {
	remaining, err := prompts.Dynamic("remain_tool_call_turn", map[string]int{
		"Remaining": l.opts.MaxTurns - turn,
	})
	if err != nil {
		return err
	}
	l.track.Exec(ctxmgr.InjectOp(func(*ctxmgr.Checkpoint) ai.Input {
		return ai.Message{Role: ai.RoleSystem, Content: remaining}
	}))
	return nil
}

// assemble requests the LLM-visible window via the bus query and blocks for
// the trace-correlated reply. The query queues behind this cycle's earlier
// events (user input, tool completions) on the agent's serial queue, so the
// snapshot always reflects them.
func (l *Loop) assemble(ctx context.Context) ([]ai.Input, error) {
	replies := make(chan bus.Event[ctxmgr.Assembled], 1)
	unsub := bus.Subscribe(l.bus, string(ctxmgr.EventContextAssembled),
		func(_ context.Context, e bus.Event[ctxmgr.Assembled]) error {
			if e.AgentID == l.ctx.ID && e.TraceID == l.ctx.TraceID {
				select {
				case replies <- e:
				default:
				}
			}
			return nil
		})
	defer unsub()

	if _, err := ctxmgr.PublishAssemble(bus.WithTrace(ctx, l.ctx.TraceID), l.bus, l.ctx.ID, false); err != nil {
		return nil, fmt.Errorf("publish assemble query: %w", err)
	}
	select {
	case e := <-replies:
		return e.Payload.Inputs, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// newID returns 8 random bytes as 16 hex chars; crypto/rand does not fail
// on supported platforms, the time-free fallback keeps IDs unique anyway.
func newID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		for i := range b {
			b[i] = byte(i * 251)
		}
	}
	return hex.EncodeToString(b[:])
}
