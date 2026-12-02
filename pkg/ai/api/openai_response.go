package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"

	openai "github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/option"
	"github.com/openai/openai-go/v3/responses"
	"github.com/openai/openai-go/v3/shared"
	otellog "go.opentelemetry.io/otel/log"

	"anyagent/pkg/ai"
	"anyagent/pkg/logs"
)

// ResponsesAdapter implements ai.Adapter for any provider speaking the
// OpenAI Responses API.
type ResponsesAdapter struct {
	AdapterID      ai.AdapterID
	DefaultBaseURL string
	EnvKey         string
	Catalog        []ai.Model
	Validate       func(model string, opts ai.Options) error
}

var _ ai.Adapter = ResponsesAdapter{}

func (a ResponsesAdapter) ID() ai.AdapterID { return a.AdapterID }
func (a ResponsesAdapter) BaseURL() string  { return a.DefaultBaseURL }

func (a ResponsesAdapter) APIKey(explicit string) string {
	if explicit != "" {
		return explicit
	}
	return os.Getenv(a.EnvKey)
}

func (a ResponsesAdapter) Models() []ai.Model { return a.Catalog }

func (a ResponsesAdapter) client(model string, opts ai.Options) *Client {
	if opts.BaseURL == "" {
		opts.BaseURL = a.DefaultBaseURL
	}
	return New(a.APIKey(opts.APIKey), model, opts)
}

func (a ResponsesAdapter) Generate(ctx context.Context, model string, opts ai.Options, inputs []ai.Input) (ai.Result, error) {
	if a.Validate != nil {
		if err := a.Validate(model, opts); err != nil {
			return ai.Result{}, err
		}
	}
	return a.client(model, opts).Generate(ctx, inputs...)
}

func (a ResponsesAdapter) GenerateStream(ctx context.Context, model string, opts ai.Options, inputs []ai.Input) (ai.Streamer, error) {
	if a.Validate != nil {
		if err := a.Validate(model, opts); err != nil {
			return nil, err
		}
	}
	return a.client(model, opts).GenerateStream(ctx, inputs...)
}

type Client struct {
	api          openai.Client
	model        string
	effort       string
	instructions string
	tools        []ai.Tool
}

func New(apiKey, model string, opts ai.Options) *Client {
	reqOpts := []option.RequestOption{option.WithAPIKey(apiKey)}
	if opts.BaseURL != "" {
		reqOpts = append(reqOpts, option.WithBaseURL(opts.BaseURL))
	}
	reqOpts = append(reqOpts, option.WithMiddleware(rawWirePayloadMiddleware(model, len(opts.Tools))))
	return &Client{
		api:          openai.NewClient(reqOpts...),
		model:        model,
		effort:       string(opts.Effort),
		instructions: opts.Instructions,
		tools:        opts.Tools,
	}
}

const maxCapturedResponseBytes = 220 * 1024

func rawWirePayloadMiddleware(model string, toolCount int) option.Middleware {
	return func(r *http.Request, next option.MiddlewareNext) (*http.Response, error) {
		ctx := r.Context()
		if !logs.OTelEnabled(ctx, otellog.SeverityInfo) {
			resp, err := next(r)
			return resp, sanitizeAPIError(err)
		}
		if r.Body != nil {
			if raw, err := io.ReadAll(r.Body); err == nil {
				_ = r.Body.Close()
				r.Body = io.NopCloser(bytes.NewReader(raw))
				r.GetBody = func() (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(raw)), nil
				}
				logs.EmitPayload(ctx, otellog.SeverityInfo, "anyagent.llm.request", raw,
					otellog.String("anyagent.log_kind", "raw_request_payload"),
					otellog.String("gen_ai.request.model", model),
					otellog.String("http.request.method", r.Method),
					otellog.String("url.path", r.URL.Path),
					otellog.String("server.address", r.URL.Host),
					otellog.Int("anyagent.request.tools", toolCount),
				)
			}
		}
		resp, err := next(r)
		if resp != nil && resp.Body != nil {
			resp.Body = &otelResponseBody{
				ctx:    ctx,
				rc:     resp.Body,
				model:  model,
				method: r.Method,
				path:   r.URL.Path,
				host:   r.URL.Host,
				status: resp.StatusCode,
			}
		}
		return resp, sanitizeAPIError(err)
	}
}

type otelResponseBody struct {
	ctx    context.Context
	rc     io.ReadCloser
	model  string
	method string
	path   string
	host   string
	status int

	mu   sync.Mutex
	buf  bytes.Buffer
	once sync.Once
}

func (b *otelResponseBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	if n > 0 {
		b.mu.Lock()
		if rem := maxCapturedResponseBytes - b.buf.Len(); rem > 0 {
			if n <= rem {
				_, _ = b.buf.Write(p[:n])
			} else {
				_, _ = b.buf.Write(p[:rem])
			}
		}
		b.mu.Unlock()
	}
	if errors.Is(err, io.EOF) {
		b.emit()
	}
	return n, err
}

func (b *otelResponseBody) Close() error {
	err := b.rc.Close()
	b.emit()
	return err
}

func (b *otelResponseBody) emit() {
	b.once.Do(func() {
		b.mu.Lock()
		raw := append([]byte(nil), b.buf.Bytes()...)
		b.mu.Unlock()
		sev := otellog.SeverityInfo
		if b.status >= http.StatusBadRequest {
			sev = otellog.SeverityError
		}
		logs.EmitPayload(b.ctx, sev, "anyagent.llm.response", raw,
			otellog.String("anyagent.log_kind", "raw_response_payload"),
			otellog.String("gen_ai.request.model", b.model),
			otellog.String("http.request.method", b.method),
			otellog.String("url.path", b.path),
			otellog.String("server.address", b.host),
			otellog.Int("http.response.status_code", b.status),
		)
	})
}

func sanitizeAPIError(err error) error {
	if err == nil {
		return nil
	}
	var apiErr *openai.Error
	if !errors.As(err, &apiErr) {
		return err
	}
	var parts []string
	if apiErr.Type != "" {
		parts = append(parts, "type="+apiErr.Type)
	}
	if apiErr.Code != "" {
		parts = append(parts, "code="+apiErr.Code)
	}
	if apiErr.Param != "" {
		parts = append(parts, "param="+apiErr.Param)
	}
	if len(parts) == 0 {
		return fmt.Errorf("provider HTTP %d", apiErr.StatusCode)
	}
	return fmt.Errorf("provider HTTP %d (%s)", apiErr.StatusCode, strings.Join(parts, " "))
}

func (c *Client) Generate(ctx context.Context, inputs ...ai.Input) (ai.Result, error) {
	params, err := c.buildParams(inputs...)
	if err != nil {
		return ai.Result{}, err
	}
	resp, err := c.api.Responses.New(ctx, params)
	if err != nil {
		return ai.Result{}, fmt.Errorf("ai: generate: %w", sanitizeAPIError(err))
	}
	if resp.Status == responses.ResponseStatusFailed {
		code := string(resp.Error.Code)
		if code == "" {
			code = "response_failed"
		}
		return ai.Result{}, fmt.Errorf("ai: generate: response failed (%s)", code)
	}
	return ai.Result{Text: resp.OutputText(), Outputs: outputItems(resp.Output)}, nil
}

func (c *Client) buildParams(inputs ...ai.Input) (responses.ResponseNewParams, error) {
	items := make(responses.ResponseInputParam, 0, len(inputs))
	for i, in := range inputs {
		if in == nil {
			return responses.ResponseNewParams{}, fmt.Errorf("ai: nil input at index %d", i)
		}
		item, err := inputItem(in)
		if err != nil {
			return responses.ResponseNewParams{}, err
		}
		items = append(items, item)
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

func inputItem(in ai.Input) (responses.ResponseInputItemUnionParam, error) {
	if in == nil {
		return responses.ResponseInputItemUnionParam{}, errors.New("ai: nil input item")
	}
	switch it := in.(type) {
	case ai.Message:
		switch it.Role {
		case ai.RoleSystem, ai.RoleDeveloper, ai.RoleUser, ai.RoleAssistant, ai.RoleNotification:
		default:
			return responses.ResponseInputItemUnionParam{}, fmt.Errorf("ai: invalid role %q", it.Role)
		}
		role := it.Role
		if role == ai.RoleNotification {
			role = ai.RoleUser
		}
		return responses.ResponseInputItemUnionParam{
			OfMessage: &responses.EasyInputMessageParam{
				Role:    responses.EasyInputMessageRole(role),
				Content: responses.EasyInputMessageContentUnionParam{OfString: openai.String(it.Content)},
			},
		}, nil
	case ai.ToolCall:
		return responses.ResponseInputItemUnionParam{
			OfFunctionCall: &responses.ResponseFunctionToolCallParam{
				CallID:    it.CallID,
				Name:      it.Name,
				Arguments: it.Arguments,
			},
		}, nil
	case ai.ToolResult:
		return responses.ResponseInputItemUnionParam{
			OfFunctionCallOutput: &responses.ResponseInputItemFunctionCallOutputParam{
				CallID: openai.String(it.CallID),
				Output: responses.ResponseInputItemFunctionCallOutputOutputUnionParam{OfString: openai.String(it.Output)},
			},
		}, nil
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
		return responses.ResponseInputItemUnionParam{OfReasoning: &item}, nil
	default:
		return responses.ResponseInputItemUnionParam{}, fmt.Errorf("ai: unsealed ai.Input implementation %T", in)
	}
}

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

func firstSummaryText(items []responses.ResponseReasoningItemSummary) string {
	for _, it := range items {
		if it.Text != "" {
			return it.Text
		}
	}
	return ""
}

func firstContentText(items []responses.ResponseOutputMessageContentUnion) string {
	for _, it := range items {
		if it.Text != "" {
			return it.Text
		}
	}
	return ""
}
