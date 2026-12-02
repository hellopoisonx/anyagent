package agent

import (
	"context"
	"sync"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
)

// EventUserInput is published when user input enters the agent loop.
const EventUserInput bus.Type = "agent.user_input"

// EventOutOfBudget is published when cumulative token usage reaches the
// budget limit; ctxmgr subscribes to it to compress the context.
const EventOutOfBudget bus.Type = "agent.out_of_budget"

// EventInstructions is published once at agent startup with the composed
// process-wide instructions (see prompts.Base).
const EventInstructions bus.Type = "agent.instructions"

// EventSkills is published once at agent startup with the rendered project
// section — AGENTS.md guidance plus the skill metadata index (see
// prompts.Project).
const EventSkills bus.Type = "agent.skills"

const EventModelDelta bus.Type = "agent.model_delta"

// EventToolCall is published when the model announces a tool call, just
// before execution. Completion travels on tools' "tools.completed"; this is
// the announcement side.
const EventToolCall bus.Type = "agent.tool_call"

type UserInput struct {
	Content string `json:"content"`
}

type Instructions struct {
	Content string `json:"content"`
}

type Skills struct {
	Content string `json:"content"`
}

// OutOfBudget is the payload of the EventOutOfBudget event: the token budget
// snapshot taken when usage reached the limit.
type OutOfBudget struct {
	Limit          int `json:"limit"`
	UsedPrompt     int `json:"usedPrompt"`
	UsedCompletion int `json:"usedCompletion"`
}

// ModelDelta is the payload of the EventModelDelta event: one streamed
// model delta.
type ModelDelta struct {
	Kind  ai.EventKind `json:"kind"`
	Delta string       `json:"delta"`
}

// ToolCall is the payload of the EventToolCall event: the model's announced
// call, verbatim from the stream.
type ToolCall struct {
	CallID    string `json:"callID"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// Context is the execution-layer state of one agent session: immutable
// session identity, model metadata, token budget, and bus event emission.
// Safe for concurrent use via its methods; ID, TenantID, and CorrelationID are
// immutable after New.
type Context struct {
	mu            sync.RWMutex
	ID            string
	TenantID      string
	CorrelationID string
	model         ModelState
	createdAt     time.Time
	updatedAt     time.Time
	budget        TokenBudget
	eventCount    int
	bus           *bus.Bus
}

type ModelState struct {
	Adapter      ai.AdapterID `json:"adapter"`
	Model        string       `json:"model"`
	Instructions string       `json:"instructions"`
}

// TokenBudget tracks cumulative usage against a total limit
// (prompt+completion). Limit 0 means unlimited.
type TokenBudget struct {
	Limit          int `json:"limit"`
	UsedPrompt     int `json:"usedPrompt"`
	UsedCompletion int `json:"usedCompletion"`
}

func (b TokenBudget) Used() int { return b.UsedPrompt + b.UsedCompletion }

// Remaining reports unused tokens, or -1 when unlimited.
func (b TokenBudget) Remaining() int {
	if b.Limit == 0 {
		return -1
	}
	return b.Limit - b.Used()
}

func (b TokenBudget) Exceeded() bool { return b.Limit > 0 && b.Used() >= b.Limit }

// New creates a session context bound to the tenant's bus (the instance
// from bus.Manager.Bus(tenantID)). Empty tenantID/id or a nil bus is a
// programming error and panics.
func New(b *bus.Bus, tenantID, id string) *Context {
	if tenantID == "" || id == "" {
		panic("agent: New: tenantID and id must be non-empty")
	}
	if b == nil {
		panic("agent: New: bus must be non-nil")
	}
	now := time.Now()
	return &Context{
		ID:            id,
		TenantID:      tenantID,
		CorrelationID: bus.NewCorrelationID(),
		createdAt:     now,
		updatedAt:     now,
		bus:           b,
	}
}

func (c *Context) SetModel(m ModelState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.model = m
	c.updatedAt = time.Now()
}

func (c *Context) Model() ModelState {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.model
}

func (c *Context) SetBudgetLimit(limit int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.budget.Limit = limit
	c.updatedAt = time.Now()
}

func (c *Context) Budget() TokenBudget {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.budget
}

func (c *Context) RecordUsage(prompt, completion int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.budget.UsedPrompt += prompt
	c.budget.UsedCompletion += completion
	c.updatedAt = time.Now()
	return c.budget.Exceeded()
}

// Stat is a point-in-time snapshot of session timestamps, token budget, and
// emitted event count.
type Stat struct {
	CreatedAt  time.Time   `json:"createdAt"`
	UpdatedAt  time.Time   `json:"updatedAt"`
	Budget     TokenBudget `json:"budget"`
	EventCount int         `json:"eventCount"`
}

// Stat returns session timestamps, token budget, and emitted event count under a single read lock.
func (c *Context) Stat() (createdAt, updatedAt time.Time, budget TokenBudget, eventCount int) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.createdAt, c.updatedAt, c.budget, c.eventCount
}

// Emit publishes a domain event on the tenant bus and increments the emitted
// event counter on success. A CorrelationID already carried by ctx is preserved;
// otherwise the session's startup CorrelationID is used.
func Emit[T any](ctx context.Context, c *Context, typ bus.Type, payload T) error {
	if bus.CorrelationIDFrom(ctx) == "" {
		ctx = bus.WithCorrelationID(ctx, c.CorrelationID)
	}
	if _, err := bus.Publish(ctx, c.bus, typ, c.ID, payload); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.eventCount++
	c.updatedAt = time.Now()
	return nil
}

func (c *Context) EmitUserInput(ctx context.Context, content string) error {
	return Emit(ctx, c, EventUserInput, UserInput{Content: content})
}

func (c *Context) EmitInstructions(ctx context.Context, content string) error {
	return Emit(ctx, c, EventInstructions, Instructions{Content: content})
}

func (c *Context) EmitSkills(ctx context.Context, content string) error {
	return Emit(ctx, c, EventSkills, Skills{Content: content})
}

func (c *Context) EmitOutOfBudget(ctx context.Context) error {
	c.mu.RLock()
	p := OutOfBudget{
		Limit:          c.budget.Limit,
		UsedPrompt:     c.budget.UsedPrompt,
		UsedCompletion: c.budget.UsedCompletion,
	}
	c.mu.RUnlock()
	return Emit(ctx, c, EventOutOfBudget, p)
}

func (c *Context) EmitModelDelta(ctx context.Context, kind ai.EventKind, delta string) error {
	return Emit(ctx, c, EventModelDelta, ModelDelta{Kind: kind, Delta: delta})
}

func (c *Context) EmitToolCall(ctx context.Context, callID, name, arguments string) error {
	return Emit(ctx, c, EventToolCall, ToolCall{CallID: callID, Name: name, Arguments: arguments})
}
