// Package agent provides the Agent execution-layer context: the full state
// of one agent session — model conversation history, token budget,
// extension fields — JSON-serializable for snapshot/restore, with a
// built-in audit ring buffer and a per-tenant event bus gateway.
//
// This is NOT the model prompt context; it is execution state owned by the
// agent loop.
package agent

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
)

// auditLimit caps the in-memory audit ring; older entries are dropped.
const auditLimit = 1024

// EventUserInput is published when user input enters the agent loop.
// Further domain event types ("agent.model_result", "agent.tool_call", …)
// are defined by their owning components following the bus "component.action"
// convention; this package owns "agent.user_input", "agent.out_of_budget",
// "agent.instructions", and "agent.skills".
const EventUserInput bus.Type = "agent.user_input"

// EventOutOfBudget is published when cumulative token usage reaches the
// budget limit; ctxmgr subscribes to it to compress the context.
const EventOutOfBudget bus.Type = "agent.out_of_budget"

// EventInstructions is published once at agent startup with the composed
// process-wide instructions (see prompts.Base); ctxmgr subscribes to it to
// seed the chain.
const EventInstructions bus.Type = "agent.instructions"

// EventSkills is published once at agent startup with the rendered project
// section — AGENTS.md guidance plus the skill metadata index (see
// prompts.Project); ctxmgr subscribes to it to seed the chain.
const EventSkills bus.Type = "agent.skills"

// EventModelDelta is published for each streamed model delta during a turn
// (reasoning or text; see ai.EventKind). Observability-only: ctxmgr does NOT
// subscribe — the loop folds the turn's outputs into the chain via
// ctxmgr.ModelOp after the stream ends, so a Track subscription would
// double-count.
const EventModelDelta bus.Type = "agent.model_delta"

// EventToolCall is published when the model announces a tool call, just
// before execution. Completion travels on tools' "tools.completed"; this is
// the announcement side.
const EventToolCall bus.Type = "agent.tool_call"

// UserInput is the payload of the EventUserInput event: the message a user
// submitted to the agent loop. The role is user by construction, so only the
// content travels on the wire.
type UserInput struct {
	Content string `json:"content"`
}

// Message projects the payload onto its conversation history item.
func (u UserInput) Message() ai.Message {
	return ai.Message{Role: ai.RoleUser, Content: u.Content}
}

// Instructions is the payload of the EventInstructions event: the composed
// process-wide instructions. The role is system by construction, so only the
// content travels on the wire.
type Instructions struct {
	Content string `json:"content"`
}

// Message projects the payload onto its conversation history item.
func (i Instructions) Message() ai.Message {
	return ai.Message{Role: ai.RoleSystem, Content: i.Content}
}

// Skills is the payload of the EventSkills event: the rendered project
// section. The role is system by construction, so only the content travels
// on the wire.
type Skills struct {
	Content string `json:"content"`
}

// Message projects the payload onto its conversation history item.
func (s Skills) Message() ai.Message {
	return ai.Message{Role: ai.RoleSystem, Content: s.Content}
}

// OutOfBudget is the payload of the EventOutOfBudget event: the token budget
// snapshot taken when usage reached the limit.
type OutOfBudget struct {
	Limit          int `json:"limit"`
	UsedPrompt     int `json:"usedPrompt"`
	UsedCompletion int `json:"usedCompletion"`
}

// ErrNotExist is returned by GetExt when the key is absent.
var ErrNotExist = errors.New("agent: extension key not found")

// ModelDelta is the payload of the EventModelDelta event: one streamed
// model delta. Kind carries the ai.EventKind ("reasoning" or "text").
type ModelDelta struct {
	Kind  string `json:"kind"`
	Delta string `json:"delta"`
}

// ToolCall is the payload of the EventToolCall event: the model's announced
// call, verbatim from the stream.
type ToolCall struct {
	CallID    string `json:"callID"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

// Context is the execution-layer state of one agent session. All exported
// fields participate in Snapshot/Restore; the mutex and the tenant bus are
// runtime-only. Safe for concurrent use.
type Context struct {
	mu        sync.RWMutex
	ID        string // execution/session ID
	TenantID  string
	TraceID   string // observability correlation; Emit injects it into every event
	CreatedAt time.Time
	UpdatedAt time.Time // refreshed on every mutation
	Model     ModelState
	Budget    TokenBudget

	ext   map[string]json.RawMessage // serialized bytes; access via SetExt/GetExt
	audit []AuditEntry               // ring, capped at auditLimit, oldest dropped
	bus   *bus.Bus                   // owning tenant bus, injected, not serialized
}

// ModelState is the model-facing portion of the session.
type ModelState struct {
	Adapter      string // ai.AdapterID
	Model        string
	Instructions string
	History      []ai.Input // conversation history; JSON codec in codec.go
}

// TokenBudget tracks cumulative usage against a total limit
// (prompt+completion). Limit 0 means unlimited.
type TokenBudget struct {
	Limit          int
	UsedPrompt     int
	UsedCompletion int
}

func (b TokenBudget) Used() int { return b.UsedPrompt + b.UsedCompletion }

// Remaining reports unused tokens, or -1 when unlimited.
func (b TokenBudget) Remaining() int {
	if b.Limit == 0 {
		return -1
	}
	return b.Limit - b.Used()
}

// Exceeded reports whether cumulative usage reached the limit.
func (b TokenBudget) Exceeded() bool { return b.Limit > 0 && b.Used() >= b.Limit }

// AuditEntry is one serialized audit record. Payload keeps the raw bytes
// because audit logs are naturally heterogeneous (any event type); callers
// decode by Type.
type AuditEntry struct {
	Seq     uint64 // the bus Event Seq this entry mirrors
	Time    time.Time
	Type    bus.Type
	Payload json.RawMessage
}

// New creates a session context bound to the tenant's bus (the instance
// from bus.Manager.Bus(tenantID)). Empty tenantID/id or a nil bus is a
// programming error and panics.
func New(tenantID, id string, b *bus.Bus) *Context {
	if tenantID == "" || id == "" {
		panic("agent: New: tenantID and id must be non-empty")
	}
	if b == nil {
		panic("agent: New: bus must be non-nil")
	}
	now := time.Now()
	return &Context{
		ID:        id,
		TenantID:  tenantID,
		TraceID:   newTraceID(),
		CreatedAt: now,
		UpdatedAt: now,
		ext:       make(map[string]json.RawMessage),
		bus:       b,
	}
}

// AppendHistory appends items to the model conversation history.
func (c *Context) AppendHistory(items ...ai.Input) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Model.History = append(c.Model.History, items...)
	c.UpdatedAt = time.Now()
}

// History returns a copy of the model conversation history.
func (c *Context) History() []ai.Input {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]ai.Input, len(c.Model.History))
	copy(out, c.Model.History)
	return out
}

// RecordUsage accumulates token usage and reports whether the budget is now
// exceeded. It only reports the flag — publishing an EventOutOfBudget event
// is the agent loop's decision; Context holds state and is a bus gateway, it
// does not hide policy.
func (c *Context) RecordUsage(prompt, completion int) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.Budget.UsedPrompt += prompt
	c.Budget.UsedCompletion += completion
	c.UpdatedAt = time.Now()
	return c.Budget.Exceeded()
}

// SetExt marshals v into the extension field under key.
func SetExt[T any](c *Context, key string, v T) error {
	data, err := json.Marshal(v)
	if err != nil {
		return fmt.Errorf("agent: marshal extension %q: %w", key, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ext == nil {
		c.ext = make(map[string]json.RawMessage)
	}
	c.ext[key] = data
	c.UpdatedAt = time.Now()
	return nil
}

// GetExt decodes the extension field under key into T. A missing key
// returns the zero value and an error matching agent.ErrNotExist.
func GetExt[T any](c *Context, key string) (T, error) {
	var zero T
	c.mu.RLock()
	raw, ok := c.ext[key]
	c.mu.RUnlock()
	if !ok {
		return zero, fmt.Errorf("%w: %q", ErrNotExist, key)
	}
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		return zero, fmt.Errorf("agent: decode extension %q: %w", key, err)
	}
	return v, nil
}

// Emit publishes a domain event on the tenant bus and, on successful
// publish, appends an audit entry carrying the same Seq and the marshaled
// payload bytes. The context's TraceID is attached to the event; ctx
// otherwise only bounds enqueue blocking. A marshal failure or publish
// failure returns an error and records no audit entry.
func Emit[T any](c *Context, ctx context.Context, typ bus.Type, payload T) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("agent: marshal event %q: %w", typ, err)
	}
	seq, err := bus.Publish(c.bus, bus.WithTrace(ctx, c.TraceID), typ, c.ID, payload)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.audit = append(c.audit, AuditEntry{Seq: seq, Time: time.Now(), Type: typ, Payload: data})
	if n := len(c.audit); n > auditLimit {
		c.audit = c.audit[n-auditLimit:]
	}
	c.UpdatedAt = time.Now()
	return nil
}

// EmitUserInput publishes EventUserInput carrying content; see Emit for the
// publish/audit semantics.
func (c *Context) EmitUserInput(ctx context.Context, content string) error {
	return Emit(c, ctx, EventUserInput, UserInput{Content: content})
}

// EmitInstructions publishes EventInstructions carrying the composed
// process-wide instructions; the agent loop emits it once at startup (see
// prompts.Base). See Emit for the publish/audit semantics.
func (c *Context) EmitInstructions(ctx context.Context, content string) error {
	return Emit(c, ctx, EventInstructions, Instructions{Content: content})
}

// EmitSkills publishes EventSkills carrying the rendered project section;
// the agent loop emits it once at startup when the .agents scan found
// anything (see prompts.Project). See Emit for the publish/audit semantics.
func (c *Context) EmitSkills(ctx context.Context, content string) error {
	return Emit(c, ctx, EventSkills, Skills{Content: content})
}

// EmitOutOfBudget publishes EventOutOfBudget with a snapshot of the current
// token budget. Callers decide when (typically once, when RecordUsage first
// reports exceeded); see Emit for the publish/audit semantics.
func (c *Context) EmitOutOfBudget(ctx context.Context) error {
	c.mu.RLock()
	p := OutOfBudget{
		Limit:          c.Budget.Limit,
		UsedPrompt:     c.Budget.UsedPrompt,
		UsedCompletion: c.Budget.UsedCompletion,
	}
	c.mu.RUnlock()
	return Emit(c, ctx, EventOutOfBudget, p)
}

// EmitModelDelta publishes EventModelDelta for one streamed model delta;
// the loop emits these per delta while streaming a turn. See Emit for the
// publish/audit semantics.
func (c *Context) EmitModelDelta(ctx context.Context, kind, delta string) error {
	return Emit(c, ctx, EventModelDelta, ModelDelta{Kind: kind, Delta: delta})
}

// EmitToolCall publishes EventToolCall announcing a model tool call before
// execution; the loop emits it once per call. See Emit for the publish/
// audit semantics.
func (c *Context) EmitToolCall(ctx context.Context, callID, name, arguments string) error {
	return Emit(c, ctx, EventToolCall, ToolCall{CallID: callID, Name: name, Arguments: arguments})
}

// Audit returns a copy of the audit ring, oldest first.
func (c *Context) Audit() []AuditEntry {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]AuditEntry, len(c.audit))
	copy(out, c.audit)
	return out
}

// Snapshot serializes the full session state.
func (c *Context) Snapshot() ([]byte, error) {
	return json.Marshal(c)
}

// Restore rebuilds a Context from snapshot data, injecting b as its tenant
// bus. Malformed data or a snapshot lacking id/tenantID is an error.
func Restore(data []byte, b *bus.Bus) (*Context, error) {
	if b == nil {
		return nil, errors.New("agent: Restore: bus must be non-nil")
	}
	c := &Context{bus: b}
	if err := json.Unmarshal(data, c); err != nil {
		return nil, fmt.Errorf("agent: Restore: %w", err)
	}
	if c.ID == "" || c.TenantID == "" {
		return nil, errors.New("agent: Restore: snapshot must carry non-empty id and tenantID")
	}
	return c, nil
}

// newTraceID returns 16 random bytes as 32 hex chars. crypto/rand does not
// fail on supported platforms; the fallback keeps IDs unique regardless.
func newTraceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		binary.BigEndian.PutUint64(b[:8], uint64(time.Now().UnixNano()))
		binary.BigEndian.PutUint64(b[8:], uint64(time.Now().UnixMicro())^uint64(1<<63))
	}
	return hex.EncodeToString(b[:])
}
