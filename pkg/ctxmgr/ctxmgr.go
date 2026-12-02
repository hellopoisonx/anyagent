// Package ctxmgr maintains one agent session's conversation as a checkpoint
// chain on the tenant bus. Loop-owned events (instructions, skills, user input,
// model outputs, and inline tool results) enter synchronously via ExecContext,
// while genuinely asynchronous out-of-band signals (async tool completions,
// mailbox/timer notifications, and out-of-budget compression) arrive via bus
// subscriptions. The compress op forks the chain at a new Head so the LLM only
// ever sees the window above it while the full agent-side history stays
// reachable.
package ctxmgr

import (
	"context"
	"errors"
	"slices"
	"sync"

	"anyagent/pkg/agent"
	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr/event"
	"anyagent/pkg/logs"
	"anyagent/pkg/resource"
	"anyagent/pkg/telemetry"
	"anyagent/pkg/tools"

	"go.uber.org/zap"
)

type OpType = event.OpType

// Op generates the new tip checkpoint from the previous tip (nil on an empty
// track). The track executes ops under its write lock, so an op must be pure
// and fast; it must not set Prev (the track owns linkage) and may return the
// previous tip unchanged to leave the chain as-is.
type Op func(prev *Checkpoint) *Checkpoint

type Checkpoint struct {
	ID      uint64
	OpType  OpType
	Op      Op
	Prev    *Checkpoint
	Payload ai.Input
	Head    bool // base of the current LLM-visible window; a compression fork

	asyncInvocationID string
}

// Track is one agent's checkpoint chain: exactly one track per agent. Event
// handlers run on bus worker goroutines, so all chain access is serialized
// through mu; events from other agents on the same tenant bus are ignored.
type Track struct {
	id string
	b  *bus.Bus

	mu             sync.RWMutex
	tip            *Checkpoint
	n              int
	pending        []pendingNotification
	open           []string
	completedEarly map[string]struct{}
	closed         bool
	unsubs         []func()
	unregClose     func()

	ckptMu     sync.Mutex
	ckptQ      []queuedCheckpoint
	ckptHead   int
	ckptWake   chan struct{}
	stopCtx    context.Context
	stopCancel context.CancelFunc
	ckptDone   chan struct{}

	closeOnce sync.Once
}

type queuedCheckpoint struct {
	ev       ContextCheckpointed
	traceCtx map[string]string
}

type pendingNotification struct {
	op            Op
	invocationID  string
	correlationID string
	traceCtx      map[string]string
}

// NewTrack creates an empty track bound to agentID on the tenant bus b and
// subscribes it to that agent's asynchronous out-of-band events:
//   - agent.EventOutOfBudget: executes compressOp forking at a new Head;
//   - tools.EventCompleted: appends async tool completions as notifications,
//     held back while a turn is open and flushed behind the closing assistant
//     message;
//   - resource.EventAgentMessage and resource.EventTimeDelivered: appends
//     inter-agent and scheduled notifications with the same turn-closing rule.
//
// Events carrying any other AgentID are ignored. A nil bus or empty agentID is
// a programming error and panics.
func NewTrack(b *bus.Bus, agentID string) (*Track, error) {
	if b == nil || agentID == "" {
		panic("ctxmgr: NewTrack: bus must be non-nil and agentID non-empty")
	}
	stopCtx, stopCancel := context.WithCancel(context.Background())
	t := &Track{
		b:              b,
		id:             agentID,
		completedEarly: make(map[string]struct{}),
		ckptWake:       make(chan struct{}, 1),
		stopCtx:        stopCtx,
		stopCancel:     stopCancel,
		ckptDone:       make(chan struct{}),
	}

	unsubs := make([]func(), 0, 4)
	cleanupSubs := func() {
		for _, unsub := range unsubs {
			if unsub != nil {
				unsub()
			}
		}
		stopCancel()
	}

	u, err := bus.Subscribe(stopCtx, b, string(agent.EventOutOfBudget), t.onOutOfBudget)
	if err != nil {
		cleanupSubs()
		return nil, err
	}
	unsubs = append(unsubs, u)

	u, err = bus.Subscribe(stopCtx, b, string(tools.EventCompleted), t.onToolCompleted)
	if err != nil {
		cleanupSubs()
		return nil, err
	}
	unsubs = append(unsubs, u)

	u, err = bus.Subscribe(stopCtx, b, string(resource.EventAgentMessage), t.onAgentMessage)
	if err != nil {
		cleanupSubs()
		return nil, err
	}
	unsubs = append(unsubs, u)

	u, err = bus.Subscribe(stopCtx, b, string(resource.EventTimeDelivered), t.onTimeDelivered)
	if err != nil {
		cleanupSubs()
		return nil, err
	}
	unsubs = append(unsubs, u)

	t.unsubs = unsubs
	go t.emitCheckpoints()

	unregClose := b.OnClose(func() { _ = t.Close() })
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		unregClose()
	} else {
		t.unregClose = unregClose
		t.mu.Unlock()
	}
	return t, nil
}

// Close unregisters the track's bus close hook, unsubscribes all bus
// listeners, and stops its background checkpoint emitter. Safe to call
// multiple times.
func (t *Track) Close() error {
	t.closeOnce.Do(func() {
		t.mu.Lock()
		t.closed = true
		unsubs := t.unsubs
		t.unsubs = nil
		unregClose := t.unregClose
		t.unregClose = nil
		t.mu.Unlock()

		if unregClose != nil {
			unregClose()
		}
		for _, unsub := range unsubs {
			if unsub != nil {
				unsub()
			}
		}
		t.stopCancel()
		<-t.ckptDone
	})
	return nil
}

// ExecContext applies op to the current tip: the returned checkpoint becomes
// the new tip, linked onto the previous one and stamped with a sequential ID,
// its provenance op, and the CorrelationID carried by ctx. An op returning the
// previous tip or nil leaves the chain unchanged. ExecContext holds the write
// lock for the whole op. When the applied op closes a turn — the new tip is
// the model's assistant message — held-back async tool outcomes are flushed
// behind it (see flushPending).
func (t *Track) ExecContext(ctx context.Context, op Op) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.execLocked(ctx, op)
	t.flushPending(ctx)
}

func (t *Track) execLocked(ctx context.Context, op Op) {
	cp := op(t.tip)
	if cp == nil || cp == t.tip {
		return
	}
	if id := cp.asyncInvocationID; id != "" {
		if _, early := t.completedEarly[id]; early {
			delete(t.completedEarly, id)
		} else {
			t.open = append(t.open, id)
		}
	}
	cp.ID = uint64(t.n + 1)
	cp.Op = op
	cp.Prev = t.tip
	t.tip = cp
	t.n++
	logs.Debug("ctxmgr: checkpoint committed",
		logs.TraceField(ctx),
		zap.String("agent_id", t.id),
		zap.Uint64("checkpoint_id", cp.ID),
		zap.String("op", string(cp.OpType)),
		zap.Bool("head", cp.Head),
	)
	t.ckptMu.Lock()
	t.ckptQ = append(t.ckptQ, queuedCheckpoint{
		ev: ContextCheckpointed{
			CheckpointID:  cp.ID,
			OpType:        cp.OpType,
			Head:          cp.Head,
			CorrelationID: bus.CorrelationIDFrom(ctx),
		},
		traceCtx: telemetry.InjectMap(ctx),
	})
	t.ckptMu.Unlock()
	select {
	case t.ckptWake <- struct{}{}:
	default:
	}
}

func (t *Track) flushPending(ctx context.Context) {
	if len(t.pending) == 0 || !turnClosed(t.tip) {
		return
	}
	for _, item := range t.pending {
		itemCtx := ctx
		if item.correlationID != "" || len(item.traceCtx) > 0 {
			itemCtx = telemetry.ExtractMap(bus.WithCorrelationID(context.Background(), item.correlationID), item.traceCtx)
		}
		t.execLocked(itemCtx, item.op)
	}
	t.pending = nil
}

func (t *Track) emitCheckpoints() {
	defer close(t.ckptDone)
	for {
		select {
		case <-t.stopCtx.Done():
			return
		case <-t.ckptWake:
			for {
				if t.stopCtx.Err() != nil {
					return
				}
				t.ckptMu.Lock()
				if t.ckptHead >= len(t.ckptQ) {
					t.ckptQ = nil
					t.ckptHead = 0
					t.ckptMu.Unlock()
					break
				}
				item := t.ckptQ[t.ckptHead]
				t.ckptQ[t.ckptHead] = queuedCheckpoint{}
				t.ckptHead++
				if t.ckptHead == len(t.ckptQ) {
					t.ckptQ = nil
					t.ckptHead = 0
				} else if t.ckptHead >= 64 && t.ckptHead*2 >= len(t.ckptQ) {
					n := copy(t.ckptQ, t.ckptQ[t.ckptHead:])
					clear(t.ckptQ[n:])
					t.ckptQ = t.ckptQ[:n]
					t.ckptHead = 0
				}
				t.ckptMu.Unlock()

				pubCtx := telemetry.ExtractMap(bus.WithCorrelationID(t.stopCtx, item.ev.CorrelationID), item.traceCtx)
				if _, err := bus.Publish(pubCtx, t.b, EventContextCheckpointed, t.id, item.ev); err != nil {
					if errors.Is(err, bus.ErrClosed) || errors.Is(err, context.Canceled) {
						return
					}
					logs.Error("ctxmgr: checkpoint notification not published",
						logs.TraceField(pubCtx),
						zap.String("agent", t.id), zap.Uint64("checkpoint", item.ev.CheckpointID), zap.Error(err))
				}
			}
		}
	}
}

func turnClosed(tip *Checkpoint) bool {
	if tip == nil {
		return true
	}
	m, ok := tip.Payload.(ai.Message)
	return ok && (m.Role == ai.RoleAssistant || m.Role == ai.RoleNotification)
}

func (t *Track) onOutOfBudget(ctx context.Context, e bus.Event[agent.OutOfBudget]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.ExecContext(ctx, compressOp())
	return nil
}

func (t *Track) onToolCompleted(ctx context.Context, e bus.Event[tools.Completed]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if id := e.Payload.InvocationID; id != "" && !t.removeOpen(id) {
		t.completedEarly[id] = struct{}{}
	}
	t.enqueueNotificationLocked(pendingNotification{
		op:            asyncToolResultOp(e.Payload),
		invocationID:  e.Payload.InvocationID,
		correlationID: e.CorrelationID,
		traceCtx:      telemetry.InjectMap(ctx),
	})
	return nil
}

func (t *Track) onAgentMessage(ctx context.Context, e bus.Event[resource.AgentMessage]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.enqueueNotificationLocked(pendingNotification{
		op:            notificationOp(e.Payload.Message()),
		correlationID: e.CorrelationID,
		traceCtx:      telemetry.InjectMap(ctx),
	})
	return nil
}

func (t *Track) onTimeDelivered(ctx context.Context, e bus.Event[resource.TimeDelivered]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.enqueueNotificationLocked(pendingNotification{
		op:            notificationOp(e.Payload.Message()),
		correlationID: e.CorrelationID,
		traceCtx:      telemetry.InjectMap(ctx),
	})
	return nil
}

func (t *Track) enqueueNotificationLocked(item pendingNotification) {
	if turnClosed(t.tip) {
		t.execLocked(telemetry.ExtractMap(bus.WithCorrelationID(context.Background(), item.correlationID), item.traceCtx), item.op)
		return
	}
	t.pending = append(t.pending, item)
}

func (t *Track) removeOpen(id string) bool {
	for i, open := range t.open {
		if open == id {
			t.open = append(t.open[:i], t.open[i+1:]...)
			return true
		}
	}
	return false
}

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

// PendingInvocationIDs returns the invocation IDs of async tool invocations
// whose results the model has not received yet: placeholders folded into the
// chain with no folded completion (still running or event in flight), plus
// outcomes held back mid-turn. Excluded are outcomes already appended behind
// the most recent assistant message — the next assemble delivers them — so
// this is exactly the pending_async_tool_calls list the status reminder
// shows the model.
func (t *Track) PendingInvocationIDs() []string {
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
