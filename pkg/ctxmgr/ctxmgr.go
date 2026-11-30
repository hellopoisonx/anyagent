// Package ctxmgr maintains one agent session's conversation as a checkpoint
// chain on the tenant bus. The track subscribes to agent events and executes
// the related Op for each: an op transforms the chain tip into a new
// checkpoint. The compress op forks the chain at a new Head so the LLM only
// ever sees the window above it while the full agent-side history stays
// reachable.
//
// Every chain operation is also available asynchronously over the bus (see
// events.go): components publish the command events EventSystem,
// EventCompress and EventInject and the query EventAssemble; the track
// answers queries with EventContextAssembled replies. The synchronous op
// constructors and Track.Exec remain the in-process interface.
package ctxmgr

import (
	"context"
	"errors"
	"slices"
	"sync"

	"anyagent/pkg/agent"
	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/resource/builtin"
	"anyagent/pkg/tools"

	"go.uber.org/zap"
)

// OpType classifies the operation that created a checkpoint.
type OpType string

// Op generates the new tip checkpoint from the previous tip (nil on an empty
// track). The track executes ops under its write lock, so an op must be pure
// and fast; it must not set Prev (the track owns linkage) and may return the
// previous tip unchanged to leave the chain as-is.
type Op func(prev *Checkpoint) *Checkpoint

type Checkpoint struct {
	ID      uint64
	OpType  OpType
	Op      Op          // the op that generated this checkpoint
	Prev    *Checkpoint // avoid memory copy before forking
	Payload ai.Input
	Head    bool // base of the current LLM-visible window; a compression fork
}

// Track is one agent's checkpoint chain: exactly one track per agent. Event
// handlers run on bus worker goroutines, so all chain access is serialized
// through mu; events from other agents on the same tenant bus are ignored.
type Track struct {
	tenantID string
	id       string // bound agent ID; only its events mutate the chain
	b        *bus.Bus

	mu  sync.RWMutex
	tip *Checkpoint
	n   int

	// pending holds async tool outcomes that arrived mid-turn: the chain
	// tip is not an assistant message, so appending there would bury the
	// result ahead of the turn's closing assistant message where no later
	// assemble replays it. They enter the chain once a turn closes
	// (Exec → flushPending).
	pending []pendingNotification

	// open holds invocation IDs of async placeholders folded into the
	// chain whose completion has not been folded yet — either still
	// running or its tools.completed event still in flight on the bus.
	// Together with pending it is the full "result not yet delivered to
	// the model" set behind PendingCallIDs; both are cleared when the
	// completion folds (direct append or held), so the status bar never
	// depends on event arrival timing.
	open []string

	pmu       sync.RWMutex
	producers map[string]func(prev *Checkpoint) ai.Input // named inject producers (see RegisterProducer)

	ckptMu   sync.Mutex
	ckptQ    []ContextCheckpointed
	ckptWake chan struct{}
}

type pendingNotification struct {
	op           Op
	invocationID string
}

// NewTrack creates an empty track bound to agentID on the tenant bus b and
// subscribes it to that agent's events: every EventUserInput executes a user
// op appending the message, every EventOutOfBudget executes a compress op
// forking the chain at a new Head, the startup events EventInstructions and
// EventSkills execute system and skills ops seeding the chain, and every
// tools.EventCompleted appends the asynchronous invocation outcome as a
// notification message — held back while a turn is open, flushed behind
// the assistant message that closes it (see onToolCompleted). It also
// accepts the command events EventSystem, EventCompress and EventInject
// and answers EventAssemble
// queries (see events.go). Events carrying any other AgentID are ignored. A
// nil bus or empty agentID is a programming error and panics.
func NewTrack(b *bus.Bus, agentID string) *Track {
	if b == nil || agentID == "" {
		panic("ctxmgr: NewTrack: bus must be non-nil and agentID non-empty")
	}
	stopCh := make(chan struct{})
	b.OnClose(func() { close(stopCh) })
	t := &Track{
		b:         b,
		id:        agentID,
		producers: map[string]func(prev *Checkpoint) ai.Input{},
		ckptWake:  make(chan struct{}, 1),
	}
	go t.emitCheckpoints(stopCh)
	bus.Subscribe(b, string(agent.EventUserInput), t.onUserInput)
	bus.Subscribe(b, string(agent.EventOutOfBudget), t.onOutOfBudget)
	bus.Subscribe(b, string(agent.EventInstructions), t.onInstructions)
	bus.Subscribe(b, string(agent.EventSkills), t.onSkills)
	bus.Subscribe(b, string(tools.EventCompleted), t.onToolCompleted)
	bus.Subscribe(b, string(builtin.EventAgentMessage), t.onAgentMessage)
	bus.Subscribe(b, string(builtin.EventTimeDelivered), t.onTimeDelivered)
	bus.Subscribe(b, string(EventSystem), t.onSystemCommand)
	bus.Subscribe(b, string(EventCompress), t.onCompressCommand)
	bus.Subscribe(b, string(EventInject), t.onInjectCommand)
	bus.Subscribe(b, string(EventAssemble), t.onAssembleRequest)
	return t
}

// Exec applies op to the current tip: the returned checkpoint becomes the new
// tip, linked onto the previous one and stamped with a sequential ID and its
// provenance op. An op returning the previous tip or nil leaves the chain
// unchanged. Exec holds the write lock for the whole op. When the applied op
// closes a turn — the new tip is the model's assistant message — held-back
// async tool outcomes are flushed behind it (see flushPending).
func (t *Track) Exec(op Op) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.execLocked(op)
	t.flushPending()
}

// execLocked is Exec's apply step under the write lock.
func (t *Track) execLocked(op Op) {
	cp := op(t.tip)
	if cp == nil || cp == t.tip {
		return
	}
	if res, ok := cp.Payload.(ai.ToolResult); ok {
		if id, isAsync := tools.AsyncPlaceholderInvocation(res.Output); isAsync {
			t.open = append(t.open, id)
		}
	}
	cp.ID = uint64(t.n + 1)
	cp.Op = op
	cp.Prev = t.tip
	t.tip = cp
	t.n++
	logs.L().Debug("complete context", zap.Any("ctx", foldChain(t.tip, true)))
	t.ckptMu.Lock()
	t.ckptQ = append(t.ckptQ, ContextCheckpointed{
		CheckpointID: cp.ID,
		OpType:       cp.OpType,
		Head:         cp.Head,
	})
	t.ckptMu.Unlock()
	select {
	case t.ckptWake <- struct{}{}:
	default:
	}
}

// flushPending appends held-back async tool outcomes once the turn has
// closed: the chain tip is the model's assistant message. They land behind
// it, so the next assemble replays them to the model — as the user-side
// carrier of the notification — instead of burying them mid-turn where no
// later assemble would deliver them.
func (t *Track) flushPending() {
	if len(t.pending) == 0 || !turnClosed(t.tip) {
		return
	}
	for _, item := range t.pending {
		t.execLocked(item.op)
	}
	t.pending = nil
}

func (t *Track) emitCheckpoints(stopCh <-chan struct{}) {
	for {
		select {
		case <-stopCh:
			return
		case <-t.ckptWake:
			for {
				t.ckptMu.Lock()
				if len(t.ckptQ) == 0 {
					t.ckptMu.Unlock()
					break
				}
				ev := t.ckptQ[0]
				t.ckptQ = t.ckptQ[1:]
				t.ckptMu.Unlock()

				if _, err := bus.Publish(t.b, context.Background(), EventContextCheckpointed, t.id, ev); err != nil {
					if errors.Is(err, bus.ErrClosed) {
						return
					}
					logs.Error("ctxmgr: checkpoint notification not published",
						zap.String("agent", t.id), zap.Uint64("checkpoint", ev.CheckpointID), zap.Error(err))
				}
			}
		}
	}
}

// turnClosed reports whether tip allows async tool outcomes into the chain:
// the model's assistant message closing a turn, or an empty chain (no turn
// in flight).
func turnClosed(tip *Checkpoint) bool {
	if tip == nil {
		return true
	}
	m, ok := tip.Payload.(ai.Message)
	return ok && (m.Role == ai.RoleAssistant || m.Role == ai.RoleNotification)
}

// onUserInput executes a user op per user-input event from the bound agent.
func (t *Track) onUserInput(_ context.Context, e bus.Event[agent.UserInput]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.Exec(userOp(e.Payload.Message()))
	return nil
}

// onOutOfBudget executes a compress op per out-of-budget event from the bound
// agent.
func (t *Track) onOutOfBudget(_ context.Context, e bus.Event[agent.OutOfBudget]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.Exec(compressOp())
	return nil
}

// onInstructions executes a system op per instructions event from the bound
// agent, seeding the chain with the composed process-wide instructions.
func (t *Track) onInstructions(_ context.Context, e bus.Event[agent.Instructions]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.Exec(SystemOp(e.Payload.Content))
	return nil
}

// onSkills executes a skills op per skills event from the bound agent,
// seeding the chain with the rendered project section.
func (t *Track) onSkills(_ context.Context, e bus.Event[agent.Skills]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.Exec(skillsOp(e.Payload.Content))
	return nil
}

// onToolCompleted folds one asynchronous tool completion from the bound
// agent into the chain as a notification message — unless a turn is still
// open (the placeholder tool result or the model's in-flight outputs are
// the chain tip): then the outcome is held back in pending until the
// closing assistant message lands (see flushPending), so it can never sit
// ahead of that message where no later assemble would deliver it.
func (t *Track) onToolCompleted(_ context.Context, e bus.Event[tools.Completed]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	// The completion is now chain state (or will be once flushed), so the
	// invocation is no longer awaiting its outcome.
	t.removeOpen(e.Payload.InvocationID)
	t.enqueueNotificationLocked(pendingNotification{
		op:           toolResultOp(e.Payload),
		invocationID: e.Payload.InvocationID,
	})
	return nil
}

func (t *Track) onAgentMessage(_ context.Context, e bus.Event[builtin.AgentMessage]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.enqueueNotificationLocked(pendingNotification{op: notificationOp(e.Payload.Message())})
	return nil
}

func (t *Track) onTimeDelivered(_ context.Context, e bus.Event[builtin.TimeDelivered]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.enqueueNotificationLocked(pendingNotification{op: notificationOp(e.Payload.Message())})
	return nil
}

func (t *Track) enqueueNotificationLocked(item pendingNotification) {
	if turnClosed(t.tip) {
		t.execLocked(item.op)
		return
	}
	t.pending = append(t.pending, item)
}

// removeOpen drops the invocation ID from the open-placeholder set. Must
// hold the write lock.
func (t *Track) removeOpen(id string) {
	for i, open := range t.open {
		if open == id {
			t.open = append(t.open[:i], t.open[i+1:]...)
			return
		}
	}
}

// Path return []*Checkpoint
func (t *Track) Path() []*Checkpoint {
	t.mu.RLock()
	defer t.mu.RUnlock()
	path := make([]*Checkpoint, t.n)
	curr := t.tip
	i := t.n - 1
	for curr != nil {
		path[i] = curr
		curr = curr.Prev
		i--
	}

	return path
}

// Inputs returns the agent-side history: payloads of every checkpoint from
// base to tip, ignoring Head boundaries. Compression forks never discard it.
func (t *Track) Inputs() []ai.Input {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return foldChain(t.tip, true)
}

// Visible returns the LLM-visible history: payloads from the tip back to and
// including the nearest Head checkpoint — exactly what is sent to the model
// after a compression fork.
func (t *Track) Visible() []ai.Input {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return foldChain(t.tip, false)
}

// PendingNotifications reports how many asynchronous tool outcomes await
// the model: those still held back mid-turn plus those already appended
// behind the most recent assistant message — none of which any assemble
// has delivered yet. The agent loop runs another turn while this is
// non-zero instead of ending the cycle with a result the model never saw.
func (t *Track) PendingNotifications() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	n := len(t.pending)
	for curr := t.tip; curr != nil; curr = curr.Prev {
		m, ok := curr.Payload.(ai.Message)
		if !ok {
			continue
		}
		switch m.Role {
		case ai.RoleAssistant:
			return n
		case ai.RoleNotification:
			n++
		}
	}
	return n
}

// PendingCallIDs returns the invocation IDs of async tool invocations whose
// results the model has not received yet: placeholders folded into the chain
// with no folded completion (still running or event in flight), plus
// outcomes held back mid-turn. Excluded are outcomes already appended behind
// the most recent assistant message — the next assemble delivers them — so
// this is exactly the pending_async_tool_calls list the status reminder
// shows the model.
func (t *Track) PendingCallIDs() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	ids := make([]string, 0, len(t.open)+len(t.pending))
	ids = append(ids, t.open...)
	for _, item := range t.pending {
		if item.invocationID != "" {
			ids = append(ids, item.invocationID)
		}
	}
	return ids
}

// foldChain collects payloads tip-ward from tip; it stops after the nearest
// Head unless full. Caller must hold the track lock or run inside an op.
func foldChain(tip *Checkpoint, full bool) []ai.Input {
	inputs := make([]ai.Input, 0)
	for curr := tip; curr != nil; curr = curr.Prev {
		inputs = append(inputs, curr.Payload)
		if curr.Head && !full {
			break
		}
	}
	slices.Reverse(inputs)
	return inputs
}
