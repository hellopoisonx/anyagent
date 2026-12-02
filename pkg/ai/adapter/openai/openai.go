package openai

import (
	"anyagent/pkg/ai"
	"anyagent/pkg/ai/api"
)

func init() {
	ai.Register(api.ResponsesAdapter{
		AdapterID:      "openai",
		DefaultBaseURL: "https://api.openai.com/v1",
		EnvKey:         "OPENAI_API_KEY",
	})
}
