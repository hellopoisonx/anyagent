// Package openai registers the built-in OpenAI adapter for the shared
// OpenAI Responses API transport.
package openai

import (
	"context"
	"os"

	"anyagent/pkg/ai"
	"anyagent/pkg/ai/api"
)

const (
	id             = ai.AdapterID("openai")
	defaultBaseURL = "https://api.openai.com/v1"
	envKey         = "OPENAI_API_KEY"
)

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

// Models returns nil: the OpenAI catalog is not pre-defined; model names
// are passed through to the API.
func (adapterImpl) Models() []ai.Model { return nil }

func (adapterImpl) Generate(ctx context.Context, model string, opts ai.Options, inputs []ai.Input) (ai.Result, error) {
	return adapterImpl{}.driver(model, opts).Generate(ctx, inputs...)
}

func (adapterImpl) GenerateStream(ctx context.Context, model string, opts ai.Options, inputs []ai.Input) (ai.Streamer, error) {
	return adapterImpl{}.driver(model, opts).GenerateStream(ctx, inputs...)
}

// driver builds the api client for one request.
func (adapterImpl) driver(model string, opts ai.Options) *api.Client {
	baseURL := opts.BaseURL
	if baseURL == "" {
		baseURL = defaultBaseURL
	}
	drvOpts := []api.Option{api.WithBaseURL(baseURL), api.WithEffort(opts.Effort), api.WithTools(opts.Tools)}
	if opts.Instructions != "" {
		drvOpts = append(drvOpts, api.WithInstructions(opts.Instructions))
	}
	return api.New(adapterImpl{}.APIKey(opts.APIKey), model, drvOpts...)
}
