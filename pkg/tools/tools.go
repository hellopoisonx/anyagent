// Package tools provides the agent tool registry: a tool pairs a
// model-facing declaration (ai.Tool: name, description, JSON-schema
// parameters) with an executable that consumes the model-produced raw
// JSON arguments and returns text for the ToolResult.
//
// Tools self-register on import, mirroring the ai adapter registry.
// The built-in meta tools (bash, read, write, edit, glob, grep) live in
// the meta subpackage; import anyagent/pkg/tools/meta to install them.
//
// Every registered tool supports synchronous and asynchronous
// invocation: the registry injects the reserved AsyncParam boolean into
// each tool's parameter schema, and an Executor dispatches on it (see
// exec.go).
package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"anyagent/pkg/ai"
)

// AsyncParam is the reserved argument the registry injects into every
// tool's parameter schema. The model sets it true to invoke the tool
// asynchronously: the Executor then returns a placeholder ToolResult
// immediately and publishes EventCompleted when the run finishes. A tool
// declaring its own parameter under this name is a programming error.
const AsyncParam = "async"

// Visibility classifies a tool's tenant isolation level.
type Visibility string

const (
	// VisibilityPreinstalled makes a tool visible to every tenant.
	VisibilityPreinstalled Visibility = "preinstalled"
	// VisibilityTenant restricts a tool to its owning TenantID.
	VisibilityTenant Visibility = "tenant"
)

// Valid reports whether v is a recognized Visibility level.
func (v Visibility) Valid() bool {
	return v == VisibilityPreinstalled || v == VisibilityTenant
}

// Definition pairs a tool's model-facing declaration (ai.Tool) with its
// registry-level tenant isolation visibility and enablement state.
type Definition struct {
	ai.Tool
	Visibility Visibility `json:"visibility"`
	TenantID   string     `json:"tenantID,omitempty"`
	Enabled    bool       `json:"enabled"`
}

// Tool is one callable function the model may invoke.
type Tool interface {
	// Definition is the tool's declaration (model-facing ai.Tool plus
	// visibility and enablement); its Name (scoped by TenantID when
	// VisibilityTenant) is the registry key.
	Definition() Definition
	// Execute runs the tool with the raw JSON arguments produced by the
	// model (ai.ToolCall.Arguments) and returns the text fed back as the
	// ToolResult output. An error means the tool could not run
	// (malformed arguments, unusable path); failures that still produced
	// output — e.g. a command's non-zero exit — are reported in the
	// output text instead.
	Execute(ctx context.Context, args string) (string, error)
}

type registryKey struct {
	tenantID string // empty for preinstalled tools
	name     string
}

// entry is one registered tool plus the derived dispatch state: the
// effective definition (AsyncParam injected into def.Parameters) and its
// compiled parameter schema for argument validation.
type entry struct {
	tool   Tool
	def    Definition
	schema *jsonschema.Schema
	perm   Permission
}

var (
	registryMu sync.RWMutex
	registry   = map[registryKey]entry{}
)

// Register adds t to the registry under its (TenantID, Name) key, replacing
// any tool already registered under that key. Invalid visibility/tenant
// configuration, a schema that rejects the AsyncParam injection or fails to
// compile, or an invalid permission tier is a programming error and panics.
func Register(t Tool) {
	if t == nil {
		panic("tools: Register: nil tool")
	}
	def := t.Definition()
	if def.Name == "" {
		panic("tools: Register: empty tool name")
	}
	if !def.Visibility.Valid() {
		panic(fmt.Sprintf("tools: Register %s: invalid visibility %q", def.Name, def.Visibility))
	}
	switch def.Visibility {
	case VisibilityPreinstalled:
		if def.TenantID != "" {
			panic(fmt.Sprintf("tools: Register %s: preinstalled tool must not set tenantID %q", def.Name, def.TenantID))
		}
	case VisibilityTenant:
		if def.TenantID == "" {
			panic(fmt.Sprintf("tools: Register %s: tenant tool requires non-empty tenantID", def.Name))
		}
	}
	params, err := injectAsyncParam(def.Parameters)
	if err != nil {
		panic(fmt.Sprintf("tools: Register %s: %v", def.Name, err))
	}
	schema, err := compileSchema(params)
	if err != nil {
		panic(fmt.Sprintf("tools: Register %s: invalid parameter schema: %v", def.Name, err))
	}
	perm := PermExec
	if p, ok := t.(Permissioner); ok && p.Permission() != "" {
		perm = p.Permission()
	}
	if !perm.Valid() {
		panic(fmt.Sprintf("tools: Register %s: invalid permission %q", def.Name, perm))
	}
	def.Parameters = params
	registryMu.Lock()
	registry[registryKey{tenantID: def.TenantID, name: def.Name}] = entry{
		tool:   t,
		def:    def,
		schema: schema,
		perm:   perm,
	}
	registryMu.Unlock()
}

// LookupForTenant returns the tool visible to tenantID under name, preferring
// a tenant-owned registration over a preinstalled one.
func LookupForTenant(tenantID, name string) (Tool, bool) {
	e, ok := lookupEntry(tenantID, name)
	if !ok || !e.def.Enabled {
		return nil, false
	}
	return e.tool, true
}

// DefinitionForTenant returns the effective Definition visible to tenantID under name.
func DefinitionForTenant(tenantID, name string) (Definition, bool) {
	e, ok := lookupEntry(tenantID, name)
	if !ok || !e.def.Enabled {
		return Definition{}, false
	}
	return e.def, true
}

// PermissionForTenant returns the Permission tier of the tool visible to tenantID under name.
func PermissionForTenant(tenantID, name string) (Permission, bool) {
	e, ok := lookupEntry(tenantID, name)
	if !ok || !e.def.Enabled {
		return "", false
	}
	return e.perm, true
}

// lookupEntry returns the registry entry visible to tenantID under name.
func lookupEntry(tenantID, name string) (entry, bool) {
	registryMu.RLock()
	defer registryMu.RUnlock()
	if tenantID != "" {
		if e, ok := registry[registryKey{tenantID: tenantID, name: name}]; ok {
			return e, true
		}
	}
	e, ok := registry[registryKey{name: name}]
	return e, ok
}

// visibleEntries returns every enabled entry visible to tenantID, sorted by
// tool name. A tenant-owned entry shadows a preinstalled tool of the same name.
func visibleEntries(tenantID string) []entry {
	registryMu.RLock()
	merged := make(map[string]entry, len(registry))
	for k, e := range registry {
		if k.tenantID == "" {
			merged[k.name] = e
		}
	}
	if tenantID != "" {
		for k, e := range registry {
			if k.tenantID == tenantID {
				merged[k.name] = e
			}
		}
	}
	registryMu.RUnlock()

	out := make([]entry, 0, len(merged))
	for _, e := range merged {
		if e.def.Enabled {
			out = append(out, e)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].def.Name < out[j].def.Name })
	return out
}

// NamesForTenant returns the sorted names of every enabled tool visible to tenantID.
func NamesForTenant(tenantID string) []string {
	entries := visibleEntries(tenantID)
	names := make([]string, len(entries))
	for i, e := range entries {
		names[i] = e.def.Name
	}
	return names
}

// DefinitionsForTenant returns the model-facing declarations of every enabled
// tool visible to tenantID — AsyncParam injected — sorted by name so requests
// are deterministic; the result feeds ai.Options.Tools directly. The caller
// must not mutate the schemas.
func DefinitionsForTenant(tenantID string) []ai.Tool {
	entries := visibleEntries(tenantID)
	defs := make([]ai.Tool, len(entries))
	for i, e := range entries {
		defs[i] = e.def.Tool
	}
	return defs
}

// RegisteredTool pairs a visible tool's effective Definition with its resolved Permission.
type RegisteredTool struct {
	Definition Definition
	Permission Permission
}

// RegisteredForTenant returns every enabled tool visible to tenantID sorted by
// name, acquiring the registry lock once.
func RegisteredForTenant(tenantID string) []RegisteredTool {
	entries := visibleEntries(tenantID)
	out := make([]RegisteredTool, len(entries))
	for i, e := range entries {
		out[i] = RegisteredTool{Definition: e.def, Permission: e.perm}
	}
	return out
}

// injectAsyncParam returns a copy of params whose properties carry the
// reserved AsyncParam boolean. The tool's own maps are never mutated.
func injectAsyncParam(params map[string]any) (map[string]any, error) {
	var props map[string]any
	if rawProps, hasProps := params["properties"]; hasProps {
		var ok bool
		props, ok = rawProps.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("parameter schema %q must be an object, got %T", "properties", rawProps)
		}
	}
	if _, reserved := props[AsyncParam]; reserved {
		return nil, fmt.Errorf("parameter %q is reserved", AsyncParam)
	}
	out := maps.Clone(params)
	if out == nil {
		out = map[string]any{"type": "object"}
	}
	newProps := maps.Clone(props)
	if newProps == nil {
		newProps = map[string]any{}
	}
	newProps[AsyncParam] = map[string]any{
		"type":        "boolean",
		"description": "Set true to run this tool asynchronously: the call returns an invocation ID immediately and the result arrives later as a notification message",
	}
	out["properties"] = newProps
	return out, nil
}

// compileSchema compiles a tool's parameter table for argument
// validation.
func compileSchema(params map[string]any) (*jsonschema.Schema, error) {
	data, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource("https://tools.local/schema.json", doc); err != nil {
		return nil, err
	}
	return c.Compile("https://tools.local/schema.json")
}
