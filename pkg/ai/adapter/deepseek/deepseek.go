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
	"fmt"
	"slices"

	"anyagent/pkg/ai"
	"anyagent/pkg/ai/api"
)

// Effort aliases accepted by the API in addition to the canonical
// none/low/high/max; they map server-side (minimal→low, medium→high,
// xhigh→high, ultra→max).
const (
	EffortXHigh ai.Effort = "xhigh"
	EffortUltra ai.Effort = "ultra"
)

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

func init() {
	ai.Register(api.ResponsesAdapter{
		AdapterID:      "deepseek",
		DefaultBaseURL: "https://api.deepseek.com",
		EnvKey:         "DEEPSEEK_API_KEY",
		Catalog:        models,
		Validate:       func(model string, opts ai.Options) error { return checkEffort(model, opts.Effort) },
	})
}

func checkEffort(model string, effort ai.Effort) error {
	if effort == "" {
		return nil
	}
	if m, ok := lookupModel(model); ok && !slices.Contains(m.Efforts, effort) {
		return fmt.Errorf("ai/deepseek: model %q does not support effort %q", model, effort)
	}
	return nil
}

func lookupModel(id string) (ai.Model, bool) {
	for _, m := range models {
		if m.ID == id {
			return m, true
		}
	}
	return ai.Model{}, false
}
