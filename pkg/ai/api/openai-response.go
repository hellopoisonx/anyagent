// Package api hosts the wire transports shared by all provider adapters.
// Every protocol maps its event feed onto the common Stream contract via
// an unexported eventSource; this file implements the OpenAI Responses
// API transport.
package api

import (
	"context"
	"errors"
	"fmt"

	openai "github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/option"
	"github.com/openai/openai-go/v3/packages/ssestream"
	"github.com/openai/openai-go/v3/responses"
	"github.com/openai/openai-go/v3/shared"

	"anyagent/pkg/ai"
)

// Client is a stateless OpenAI Responses API driver.
type Client struct {
	api          openai.Client
	model        string
	effort       string
	instructions string
	tools        []ai.Tool
}

// New builds a driver bound to one model. url defaults to the official
// OpenAI endpoint; effort defaults to the API's own default.
func New(apiKey, model string, opts ...Option) *Client {
	var cfg config
	cfg.reqOpts = append(cfg.reqOpts, option.WithAPIKey(apiKey))
	for _, o := range opts {
		o(&cfg)
	}
	return &Client{api: openai.NewClient(cfg.reqOpts...), model: model, effort: cfg.effort, instructions: cfg.instructions, tools: cfg.tools}
}

type config struct {
	reqOpts      []option.RequestOption
	effort       string
	instructions string
	tools        []ai.Tool
}

// Option configures the driver.
type Option func(*config)

// WithBaseURL overrides the endpoint root; the SDK appends /responses.
func WithBaseURL(url string) Option {
	return func(c *config) { c.reqOpts = append(c.reqOpts, option.WithBaseURL(url)) }
}

// WithEffort sets the reasoning effort ("minimal", "low", "medium", "high").
// Empty leaves the API default in effect.
func WithEffort(e ai.Effort) Option {
	return func(c *config) { c.effort = string(e) }
}

// WithInstructions sets the system-level instructions parameter.
// Empty sends no instructions field.
func WithInstructions(s string) Option {
	return func(c *config) { c.instructions = s }
}

// WithTools declares functions the model may call. Empty declares none.
func WithTools(tools []ai.Tool) Option {
	return func(c *config) { c.tools = tools }
}

// Generate sends the input items to the model and returns the generated
// text plus the non-text output items.
func (c *Client) Generate(ctx context.Context, inputs ...ai.Input) (ai.Result, error) {
	params, err := c.buildParams(inputs...)
	if err != nil {
		return ai.Result{}, err
	}
	resp, err := c.api.Responses.New(ctx, params)
	if err != nil {
		return ai.Result{}, fmt.Errorf("ai: generate: %w", err)
	}
	return ai.Result{Text: resp.OutputText(), Outputs: outputItems(resp.Output)}, nil
}

// buildParams validates the input items and assembles the request shared
// by Generate and GenerateStream.
func (c *Client) buildParams(inputs ...ai.Input) (responses.ResponseNewParams, error) {
	items := make(responses.ResponseInputParam, 0, len(inputs))
	for _, in := range inputs {
		if m, ok := in.(ai.Message); ok {
			switch m.Role {
			case ai.RoleSystem, ai.RoleDeveloper, ai.RoleUser, ai.RoleAssistant, ai.RoleNotification:
			default:
				return responses.ResponseNewParams{}, fmt.Errorf("ai: invalid role %q", m.Role)
			}
		}
		items = append(items, inputItem(in))
	}
	params := responses.ResponseNewParams{
		Model: shared.ResponsesModel(c.model),
		Input: responses.ResponseNewParamsInputUnion{
			OfInputItemList: items,
		},
	}
	if c.instructions != "" {
		params.Instructions = openai.String(c.instructions)
	}
	if c.effort != "" {
		params.Reasoning = shared.ReasoningParam{Effort: shared.ReasoningEffort(c.effort)}
	}
	if len(c.tools) > 0 {
		tools := make([]responses.ToolUnionParam, len(c.tools))
		for i, t := range c.tools {
			tools[i] = responses.ToolUnionParam{
				OfFunction: &responses.FunctionToolParam{
					Name:        t.Name,
					Description: openai.String(t.Description),
					Parameters:  t.Parameters,
				},
			}
		}
		params.Tools = tools
	}
	return params, nil
}

// inputItem maps one generic input item onto the Responses wire format.
// The default case is unreachable: ai.Input is sealed to the four item
// types in package ai.
func inputItem(in ai.Input) responses.ResponseInputItemUnionParam {
	switch it := in.(type) {
	case ai.Message:
		// RoleNotification has no wire counterpart; it rides as a user
		// message (see ai.RoleNotification).
		role := it.Role
		if role == ai.RoleNotification {
			role = ai.RoleUser
		}
		return responses.ResponseInputItemUnionParam{
			OfMessage: &responses.EasyInputMessageParam{
				Role:    responses.EasyInputMessageRole(role),
				Content: responses.EasyInputMessageContentUnionParam{OfString: openai.String(it.Content)},
			},
		}
	case ai.ToolCall:
		return responses.ResponseInputItemUnionParam{
			OfFunctionCall: &responses.ResponseFunctionToolCallParam{
				CallID:    it.CallID,
				Name:      it.Name,
				Arguments: it.Arguments,
			},
		}
	case ai.ToolResult:
		return responses.ResponseInputItemUnionParam{
			OfFunctionCallOutput: &responses.ResponseInputItemFunctionCallOutputParam{
				CallID: openai.String(it.CallID),
				Output: responses.ResponseInputItemFunctionCallOutputOutputUnionParam{OfString: openai.String(it.Output)},
			},
		}
	case ai.Reasoning:
		item := responses.ResponseReasoningItemParam{ID: it.ID}
		if it.Summary != "" {
			item.Summary = []responses.ResponseReasoningItemSummaryParam{{Text: it.Summary}}
		}
		if it.Content != "" {
			item.Content = []responses.ResponseReasoningItemContentParam{{Text: it.Content}}
		}
		if it.EncryptedContent != "" {
			item.EncryptedContent = openai.String(it.EncryptedContent)
		}
		return responses.ResponseInputItemUnionParam{OfReasoning: &item}
	default:
		panic(fmt.Sprintf("ai: unsealed ai.Input implementation %T", in))
	}
}

// outputItems maps non-text output items for agent-loop replay: function
// calls and reasoning. Assistant message text is carried by Result.Text;
// the caller decides when and whether to append the assistant message.
// Other output types are not consumed by agent orchestration and skipped.
func outputItems(out []responses.ResponseOutputItemUnion) []ai.Input {
	var items []ai.Input
	for _, o := range out {
		switch o.Type {
		case "function_call":
			items = append(items, ai.ToolCall{CallID: o.CallID, Name: o.Name, Arguments: o.Arguments.OfString})
		case "reasoning":
			items = append(items, ai.Reasoning{
				ID:               o.ID,
				Summary:          firstSummaryText(o.Summary),
				Content:          firstContentText(o.Content),
				EncryptedContent: o.EncryptedContent,
			})
		}
	}
	return items
}

// firstSummaryText returns the first non-empty summary text.
func firstSummaryText(items []responses.ResponseReasoningItemSummary) string {
	for _, it := range items {
		if it.Text != "" {
			return it.Text
		}
	}
	return ""
}

// firstContentText returns the first non-empty content text.
func firstContentText(items []responses.ResponseOutputMessageContentUnion) string {
	for _, it := range items {
		if it.Text != "" {
			return it.Text
		}
	}
	return ""
}

// responsesSource maps OpenAI Responses SSE events onto the generic
// stream contract.
type responsesSource struct {
	sse *ssestream.Stream[responses.ResponseStreamEventUnion]
}

var _ eventSource = (*responsesSource)(nil)

func (s *responsesSource) next() (ai.Event, *ai.Result, error) {
	for s.sse.Next() {
		e := s.sse.Current()
		switch e.Type {
		case "response.output_text.delta":
			return ai.Event{Kind: ai.EventText, Delta: e.Delta}, nil, nil
		case "response.reasoning_text.delta", "response.reasoning_summary_text.delta":
			return ai.Event{Kind: ai.EventReasoning, Delta: e.Delta}, nil, nil
		case "response.completed", "response.failed", "response.incomplete":
			var r responses.Response
			switch e.Type {
			case "response.failed":
				r = e.AsResponseFailed().Response
			case "response.incomplete":
				r = e.AsResponseIncomplete().Response
			default:
				r = e.AsResponseCompleted().Response
			}
			return ai.Event{}, &ai.Result{Text: r.OutputText(), Outputs: outputItems(r.Output)}, nil
		case "error":
			return ai.Event{}, nil, fmt.Errorf("ai: generate stream: %s", e.AsError().Message)
		}
	}
	if err := s.sse.Err(); err != nil {
		return ai.Event{}, nil, fmt.Errorf("ai: generate stream: %w", err)
	}
	// The connection ended without a terminal event: protocol violation,
	// not a partial success.
	return ai.Event{}, nil, errors.New("ai: generate stream: ended without a terminal event")
}

func (s *responsesSource) close() error { return s.sse.Close() }
