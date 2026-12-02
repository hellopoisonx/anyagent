// Package ai routes generation requests to provider adapters speaking the
// OpenAI Responses API. Every request locates its model by (adapter, model).
// Adapters self-register on import (driver pattern); import the ones you
// need:
//
//	import _ "anyagent/pkg/ai/adapter/openai" // built-in OpenAI provider
//	import _ "anyagent/pkg/ai/adapter/deepseek"
package ai

import (
	"context"
	"fmt"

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
	Tools  []Tool
	// APIKey overrides the provider key; empty uses the adapter's standard
	// environment variable (OPENAI_API_KEY / DEEPSEEK_API_KEY).
	APIKey  string
	BaseURL string
	// Effort sets the reasoning effort ("minimal", "low", "medium", "high");
	// empty leaves the API default.
	Effort Effort
	Inputs []Input
}

// Models returns the adapter's built-in model catalog; empty for adapters
// without a pre-defined catalog. Unknown adapters return an error.
func Models(id AdapterID) ([]Model, error) {
	a, ok := Lookup(id)
	if !ok {
		return nil, fmt.Errorf("ai: unknown adapter %q (import anyagent/pkg/ai/adapter/<name> to register it)", id)
	}
	return a.Models(), nil
}

// Generate executes one model request through the named adapter.
//
// Stateless rolling multi-turn: extend the conversation with Outputs (and
// the assistant Message when you want it replayed), then pass it as the
// next request's Inputs:
//
//	conv := append(conv, res.Outputs...)                                 // reasoning + tool calls
//	conv = append(conv, Message{Role: RoleAssistant, Content: res.Text}) // caller decides
//	next := Request{Adapter: req.Adapter, Model: req.Model, Instructions: req.Instructions, System: req.System, Inputs: conv}
func Generate(ctx context.Context, req Request) (Result, error) {
	a, inputs, err := resolve(ctx, req)
	if err != nil {
		return Result{}, err
	}
	return a.Generate(ctx, req.Model, requestOptions(req), inputs)
}

// GenerateStream executes one model request through the named adapter,
// streaming text/reasoning deltas; after Next returns false, Streamer.Result
// carries the same terminal state as Generate.
func GenerateStream(ctx context.Context, req Request) (Streamer, error) {
	a, inputs, err := resolve(ctx, req)
	if err != nil {
		return nil, err
	}
	return a.GenerateStream(ctx, req.Model, requestOptions(req), inputs)
}

func resolve(ctx context.Context, req Request) (Adapter, []Input, error) {
	if req.Adapter == "" {
		return nil, nil, fmt.Errorf("ai: adapter required")
	}
	if req.Model == "" {
		return nil, nil, fmt.Errorf("ai: model required")
	}
	a, ok := Lookup(req.Adapter)
	if !ok {
		return nil, nil, fmt.Errorf("ai: unknown adapter %q (import anyagent/pkg/ai/adapter/<name> to register it)", req.Adapter)
	}
	inputs := append(append(make([]Input, 0, len(req.System)+len(req.Inputs)), req.System...), req.Inputs...)
	logs.Debug("ai: request resolved",
		logs.TraceField(ctx),
		zap.String("adapter", string(req.Adapter)),
		zap.String("model", req.Model),
		zap.Int("system_items", len(req.System)),
		zap.Int("instruction_bytes", len(req.Instructions)),
		zap.Int("input_items", len(req.Inputs)),
		zap.Int("tools", len(req.Tools)),
	)
	return a, inputs, nil
}

func requestOptions(req Request) Options {
	return Options{
		APIKey:       req.APIKey,
		BaseURL:      req.BaseURL,
		Effort:       req.Effort,
		Instructions: req.Instructions,
		Tools:        req.Tools,
	}
}
