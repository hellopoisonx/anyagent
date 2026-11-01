// Package ai routes generation requests to provider adapters speaking the
// OpenAI Responses API. Every request locates its model by (adapter, model).
// Adapters self-register on import (driver pattern); import the ones you
// need:
//
//	import _ "agent-demo/ai/adapter/openai" // built-in OpenAI provider
//	import _ "agent-demo/ai/adapter/deepseek"
package ai

import (
	"context"
	"fmt"
	"strings"

	"anyagent/pkg/logs"

	"go.uber.org/zap"
)

// Request locates one generation: (Adapter, Model) plus per-request
// overrides. Empty optional fields fall back to the adapter's provider
// defaults.
type Request struct {
	// Adapter names the provider adapter (required).
	Adapter AdapterID
	// Model is the provider model name (required), e.g. "deepseek-flash".
	Model string
	// Instructions is the system prompt, sent as the Responses API
	// instructions parameter (highest-priority system-level directive).
	Instructions string
	// System carries static prefix items (skill metadata etc.), sent as
	// system/developer messages ahead of Inputs on the wire.
	System []Input
	// Tools declares functions the model may call; empty declares none.
	Tools []Tool
	// APIKey overrides the provider key; empty uses the adapter's standard
	// environment variable (OPENAI_API_KEY / DEEPSEEK_API_KEY).
	APIKey string
	// BaseURL overrides the provider endpoint root; empty uses the default.
	BaseURL string
	// Effort sets the reasoning effort ("minimal", "low", "medium", "high");
	// empty leaves the API default.
	Effort Effort
	// Inputs are the conversation items for this request.
	Inputs []Input
}

// Models returns the adapter's built-in model catalog; empty for adapters
// without a pre-defined catalog. Unknown adapters return an error.
func Models(id AdapterID) ([]Model, error) {
	a, ok := Lookup(id)
	if !ok {
		return nil, fmt.Errorf("ai: unknown adapter %q (import its internal package to register it)", id)
	}
	return a.Models(), nil
}

// Response carries the generated text, the request's dynamic input items
// for extension, and the non-text output items for the next turn. Inputs
// echoes the dynamic part req.Inputs only — System is not included, pass
// it again each turn. Outputs holds function_call/reasoning items; the
// assistant text is Text, and appending the assistant message is the
// caller's decision.
type Response struct {
	Text    string
	Inputs  []Input
	Outputs []Input
}

// Stream streams deltas from GenerateStream; after Next returns false,
// Response carries the terminal state (Inputs echoes req.Inputs only,
// same contract as Generate's Response).
type Stream struct {
	inner  Streamer
	inputs []Input
	// audit carries the bookkeeping to record one entry when the stream
	// terminates (normally or via Close) or fails mid-stream.
}

// Next advances to the next delta, returning false at the terminal event,
// on error, or when the stream ends prematurely.
func (s *Stream) Next() bool {
	return s.inner.Next()
}

// Event returns the most recent delta delivered by Next.
func (s *Stream) Event() Event { return s.inner.Event() }

// Response returns the terminal state; meaningful only after Next has
// returned false without error.
func (s *Stream) Response() Response {
	r := s.inner.Result()
	return Response{Text: r.Text, Inputs: s.inputs, Outputs: r.Outputs}
}

// Err reports the first failure encountered while streaming, if any.
func (s *Stream) Err() error { return s.inner.Err() }

// Close releases the underlying connection. Safe to call more than once.
// Closes without a prior terminal Next record the audit entry as an
// early close, then release.
func (s *Stream) Close() error {
	return s.inner.Close()
}

// Generate executes one model request through the named adapter.
//
// Stateless rolling multi-turn: extend the conversation with Outputs (and
// the assistant Message when you want it replayed), then pass it as the
// next request's Inputs:
//
//	conv := append(conv, resp.Outputs...)                                 // reasoning + tool calls
//	conv = append(conv, Message{Role: RoleAssistant, Content: resp.Text}) // caller decides
//	next := Request{Adapter: req.Adapter, Model: req.Model, Instructions: req.Instructions, System: req.System, Inputs: conv}
func Generate(ctx context.Context, req Request) (Response, error) {
	a, inputs, err := resolve(req)
	if err != nil {
		return Response{}, err
	}
	r, err := a.Generate(ctx, req.Model, requestOptions(req), inputs)
	if err != nil {
		return Response{}, err
	}
	return Response{Text: r.Text, Inputs: req.Inputs, Outputs: r.Outputs}, nil
}

// GenerateStream executes one model request through the named adapter,
// streaming text/reasoning deltas; after Next returns false, Stream
// carries the same terminal state as Generate.
func GenerateStream(ctx context.Context, req Request) (*Stream, error) {
	a, inputs, err := resolve(req)
	if err != nil {
		// Nothing went out on the wire; nothing to audit.
		return nil, err
	}
	s, err := a.GenerateStream(ctx, req.Model, requestOptions(req), inputs)
	if err != nil {
		return nil, err
	}
	return &Stream{inner: s, inputs: req.Inputs}, nil
}

// resolve validates the request, locates the adapter, and concatenates
// System + Inputs for the wire.
func resolve(req Request) (Adapter, []Input, error) {
	if req.Adapter == "" {
		return nil, nil, fmt.Errorf("ai: adapter required")
	}
	if req.Model == "" {
		return nil, nil, fmt.Errorf("ai: model required")
	}
	a, ok := Lookup(req.Adapter)
	if !ok {
		return nil, nil, fmt.Errorf("ai: unknown adapter %q (import its internal package to register it)", req.Adapter)
	}
	// Copy so later caller appends cannot touch req.System's backing array.
	inputs := append(append(make([]Input, 0, len(req.System)+len(req.Inputs)), req.System...), req.Inputs...)
	logs.Debug("ai.request.system_prefix", zap.Int("items", len(req.System)), zap.String("text", systemPrefixText(req.System)))
	logs.Debug("ai.request.instructions", zap.Int("bytes", len(req.Instructions)), zap.String("text", req.Instructions))
	return a, inputs, nil
}

// systemPrefixText renders the static System prefix items for debug logging.
func systemPrefixText(system []Input) string {
	var b strings.Builder
	for i, item := range system {
		if i > 0 {
			b.WriteString("\n---\n")
		}
		switch it := item.(type) {
		case Message:
			fmt.Fprintf(&b, "[%s] %s", it.Role, it.Content)
		case Reasoning:
			fmt.Fprintf(&b, "[reasoning id=%s] %s", it.ID, it.Summary)
		case ToolCall:
			fmt.Fprintf(&b, "[tool_call id=%s name=%s] %s", it.CallID, it.Name, it.Arguments)
		case ToolResult:
			fmt.Fprintf(&b, "[tool_result id=%s] %s", it.CallID, it.Output)
		default:
			fmt.Fprintf(&b, "[%T] %v", item, item)
		}
	}
	return b.String()
}

// requestOptions maps the request onto per-request adapter options.
func requestOptions(req Request) Options {
	return Options{
		APIKey:       req.APIKey,
		BaseURL:      req.BaseURL,
		Effort:       req.Effort,
		Instructions: req.Instructions,
		Tools:        req.Tools,
	}
}
