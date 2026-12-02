// Generic conversation and streaming types shared by every provider
// (OpenAI Responses API shape). Providers map them onto their wire
// format; nothing here depends on a provider SDK.
package ai

// Role of a Message.
type Role string

const (
	RoleSystem    Role = "system"
	RoleDeveloper Role = "developer"
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	// RoleNotification marks an agent-side notification message — e.g. the
	// result of an asynchronous tool invocation. Wire protocols map it
	// onto RoleUser (providers reject trailing tool_result items), while
	// the distinct role lets the agent side tell it apart from genuine
	// user input.
	RoleNotification Role = "notification"
)

// Message is a conversation turn.
type Message struct {
	Role    Role   `json:"role"`
	Content string `json:"content"`
}

// ToolCall replays an assistant function call so its ToolResult
// can follow in the same input list.
type ToolCall struct {
	CallID    string `json:"call_id"` // model-generated call id
	Name      string `json:"name"`
	Arguments string `json:"arguments"` // raw JSON arguments
}

// ToolResult is a tool's output for a preceding ToolCall.
type ToolResult struct {
	CallID string `json:"call_id"`
	Output string `json:"output"`
}

// Tool declares a callable function the model may invoke; Parameters is
// the JSON schema of its arguments object.
type Tool struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Parameters  map[string]any `json:"parameters,omitempty"`
}

// Reasoning replays a model reasoning item that precedes a ToolCall.
// Provider support varies: OpenAI replays ID + Summary + EncryptedContent
// (required for stateless store=false); DeepSeek merges plain Content and
// ignores Summary/EncryptedContent. Fill only what the provider returned.
type Reasoning struct {
	ID               string `json:"id,omitempty"`
	Summary          string `json:"summary,omitempty"`
	Content          string `json:"content,omitempty"` // plain chain-of-thought text
	EncryptedContent string `json:"encrypted_content,omitempty"`
}

// Input is one request item: Message, ToolCall, ToolResult, or Reasoning.
// Sealed to those four types; the provider transport maps them onto the
// wire format.
type Input interface {
	isItem()
}

func (Message) isItem()    {}
func (ToolCall) isItem()   {}
func (ToolResult) isItem() {}
func (Reasoning) isItem()  {}

// Result carries one generation's output: the aggregated text plus the
// non-text output items (function_call, reasoning) for agent-loop replay.
type Result struct {
	Text    string  `json:"text"`
	Outputs []Input `json:"outputs,omitempty"`
}

// Effort is a reasoning effort level.
type Effort string

const (
	EffortNone    Effort = "none" // disable reasoning (provider-dependent)
	EffortMinimal Effort = "minimal"
	EffortLow     Effort = "low"
	EffortMedium  Effort = "medium"
	EffortHigh    Effort = "high"
	EffortMax     Effort = "max"
)

// EventKind discriminates stream deltas.
type EventKind string

const (
	// EventText marks an assistant output_text delta.
	EventText EventKind = "text"
	// EventReasoning marks a reasoning delta (plain content or summary).
	EventReasoning EventKind = "reasoning"
)

// Event is one streamed delta.
type Event struct {
	Kind  EventKind `json:"kind"`
	Delta string    `json:"delta"`
}

// Streamer consumes one streamed generation. Next drives the event loop;
// Event returns the latest delta; after Next returns false, Result
// carries the terminal state and Err any failure. The provider transport
// supplies the implementation.
type Streamer interface {
	Next() bool
	Event() Event
	Result() Result
	Err() error
	Close() error
}
