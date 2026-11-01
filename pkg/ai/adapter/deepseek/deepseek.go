// Package deepseek registers the DeepSeek adapter. DeepSeek serves the
// OpenAI Responses API at https://api.deepseek.com (stateless: no store,
// previous_response_id, or include; reasoning replays as plain content).
//
// Model catalog and effort levels follow the official docs:
//   - https://api-docs.deepseek.com/zh-cn/quick_start/pricing
//   - https://api-docs.deepseek.com/zh-cn/guides/thinking_mode
//   - https://api-docs.deepseek.com/zh-cn/guides/vision
package deepseek

import (
	"slices"
	"context"
	"fmt"
	"os"

	"anyagent/pkg/ai"
	"anyagent/pkg/ai/api"
)

const (
	id             = ai.AdapterID("deepseek")
	defaultBaseURL = "https://api.deepseek.com"
	envKey         = "DEEPSEEK_API_KEY"
)

// Effort aliases accepted by the API in addition to the canonical
// none/low/high/max; they map server-side (minimal→low, medium→high,
// xhigh→high, ultra→max).
const (
	EffortXHigh ai.Effort = "xhigh"
	EffortUltra ai.Effort = "ultra"
)

// models follows the official docs: both models are thinking-mode by
// default (effort high), 1M context, 384K max output; vision is
// deepseek-flash only. Retired names (deepseek-v4-flash,
// deepseek-v4-flash-vision-exp) still route to deepseek-flash.
var models = []ai.Model{
	{
		ID:              "deepseek-flash",
		ContextTokens:   1_000_000,
		MaxOutputTokens: 384_000,
		Vision:          true,
		Efforts: []ai.Effort{
			ai.EffortNone, ai.EffortMinimal, ai.EffortLow, ai.EffortMedium,
			ai.EffortHigh, EffortXHigh, ai.EffortMax, EffortUltra,
		},
		DefaultEffort: ai.EffortHigh,
	},
	{
		ID:              "deepseek-v4-pro",
		ContextTokens:   1_000_000,
		MaxOutputTokens: 384_000,
		Vision:          false,
		Efforts: []ai.Effort{
			ai.EffortNone, ai.EffortMinimal, ai.EffortLow, ai.EffortMedium,
			ai.EffortHigh, EffortXHigh, ai.EffortMax, EffortUltra,
		},
		DefaultEffort: ai.EffortHigh,
	},
}

func init() { ai.Register(adapterImpl{}) }

type adapterImpl struct{}

func (adapterImpl) ID() ai.AdapterID { return id }

func (adapterImpl) BaseURL() string { return defaultBaseURL }

func (adapterImpl) APIKey(explicit string) string {
	if explicit != "" {
		return explicit
	}
	return os.Getenv(envKey)
}

func (adapterImpl) Models() []ai.Model { return models }

func (adapterImpl) Generate(ctx context.Context, model string, opts ai.Options, inputs []ai.Input) (ai.Result, error) {
	if err := checkEffort(model, opts.Effort); err != nil {
		return ai.Result{}, err
	}
	drv := api.New(adapterImpl{}.APIKey(opts.APIKey), model, driverOpts(opts)...)
	return drv.Generate(ctx, inputs...)
}

func (adapterImpl) GenerateStream(ctx context.Context, model string, opts ai.Options, inputs []ai.Input) (ai.Streamer, error) {
	if err := checkEffort(model, opts.Effort); err != nil {
		return nil, err
	}
	drv := api.New(adapterImpl{}.APIKey(opts.APIKey), model, driverOpts(opts)...)
	return drv.GenerateStream(ctx, inputs...)
}

// checkEffort rejects efforts the catalog model does not support before
// any HTTP traffic.
func checkEffort(model string, effort ai.Effort) error {
	if effort == "" {
		return nil
	}
	if m, ok := lookupModel(model); ok && !containsEffort(m.Efforts, effort) {
		return fmt.Errorf("ai/deepseek: model %q does not support effort %q", model, effort)
	}
	return nil
}

// driverOpts assembles the api client options for one request.
func driverOpts(opts ai.Options) []api.Option {
	baseURL := opts.BaseURL
	if baseURL == "" {
		baseURL = defaultBaseURL
	}
	drvOpts := []api.Option{api.WithBaseURL(baseURL), api.WithEffort(opts.Effort), api.WithTools(opts.Tools)}
	if opts.Instructions != "" {
		drvOpts = append(drvOpts, api.WithInstructions(opts.Instructions))
	}
	return drvOpts
}

// lookupModel finds a catalog entry by wire model name. Unknown names
// (custom or retired aliases) pass through to the API unchecked.
func lookupModel(id string) (ai.Model, bool) {
	for _, m := range models {
		if m.ID == id {
			return m, true
		}
	}
	return ai.Model{}, false
}

func containsEffort(efforts []ai.Effort, e ai.Effort) bool {
	return slices.Contains(efforts, e)
}
