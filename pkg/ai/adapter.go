// Provider adapter contract and registry. Requests locate a model by
// (adapter, model); adapters self-register on import.
package ai

import (
	"context"
	"fmt"
	"sort"
	"sync"
)

// AdapterID names a provider adapter, e.g. "openai" or "deepseek".
type AdapterID string

// Options are per-request overrides; empty fields fall back to the
// adapter's provider defaults.
type Options struct {
	APIKey       string // empty → adapter env fallback
	BaseURL      string // empty → adapter default endpoint
	Effort       Effort // empty → API default
	Instructions string // empty → no instructions param
	Tools        []Tool // empty declares no tools
}

// Model is one ready-to-use model of a provider, pre-defined from the
// provider's official documentation.
type Model struct {
	ID              string   `json:"id"`                          // wire model name, e.g. "deepseek-flash"
	ContextTokens   int      `json:"context_tokens,omitempty"`    // context window in tokens
	MaxOutputTokens int      `json:"max_output_tokens,omitempty"` // max output tokens per request
	Vision          bool     `json:"vision"`                      // image input support
	Efforts         []Effort `json:"efforts,omitempty"`           // accepted reasoning efforts; nil → no effort control
	DefaultEffort   Effort   `json:"default_effort,omitempty"`    // API default when request effort is empty
}

// Adapter owns generation for one provider.
type Adapter interface {
	ID() AdapterID
	// BaseURL is the provider's Responses API root; the transport appends
	// /responses.
	BaseURL() string
	// APIKey returns explicit, or the provider's standard env fallback when
	// explicit is empty.
	APIKey(explicit string) string
	// Models is the adapter's built-in model catalog. May be empty.
	Models() []Model
	// Generate executes one model request. inputs may be nil.
	Generate(ctx context.Context, model string, opts Options, inputs []Input) (Result, error)
	// GenerateStream executes one model request, streaming deltas; the
	// terminal Result is available via the Streamer after Next returns
	// false.
	GenerateStream(ctx context.Context, model string, opts Options, inputs []Input) (Streamer, error)
}

var (
	registryMu sync.RWMutex
	registry   = map[AdapterID]Adapter{}
)

// Register adds a to the registry. Passing a nil adapter, an empty ID, or a
// duplicate ID is a programming error and panics.
func Register(a Adapter) {
	if a == nil {
		panic("ai: Register: nil adapter")
	}
	id := a.ID()
	if id == "" {
		panic("ai: Register: empty adapter ID")
	}
	registryMu.Lock()
	defer registryMu.Unlock()
	if _, exists := registry[id]; exists {
		panic(fmt.Sprintf("ai: Register: duplicate adapter %q", id))
	}
	registry[id] = a
}

// Lookup returns the adapter registered under id.
func Lookup(id AdapterID) (Adapter, bool) {
	registryMu.RLock()
	a, ok := registry[id]
	registryMu.RUnlock()
	return a, ok
}

// Adapters returns every registered adapter sorted by ID.
func Adapters() []Adapter {
	registryMu.RLock()
	out := make([]Adapter, 0, len(registry))
	for _, a := range registry {
		out = append(out, a)
	}
	registryMu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID() < out[j].ID() })
	return out
}
