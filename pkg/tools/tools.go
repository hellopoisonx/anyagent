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

	"github.com/santhosh-tekuri/jsonschema/v6"

	"anyagent/pkg/ai"
)

// AsyncParam is the reserved argument the registry injects into every
// tool's parameter schema. The model sets it true to invoke the tool
// asynchronously: the Executor then returns a placeholder ToolResult
// immediately and publishes EventCompleted when the run finishes. A tool
// declaring its own parameter under this name is a programming error.
const AsyncParam = "async"

// Tool is one callable function the model may invoke.
type Tool interface {
	// Definition is the model-facing declaration; its Name is the
	// registry key.
	Definition() ai.Tool
	// Execute runs the tool with the raw JSON arguments produced by the
	// model (ai.ToolCall.Arguments) and returns the text fed back as the
	// ToolResult output. An error means the tool could not run
	// (malformed arguments, unusable path); failures that still produced
	// output — e.g. a command's non-zero exit — are reported in the
	// output text instead.
	Execute(ctx context.Context, args string) (string, error)
}

// entry is one registered tool plus the derived dispatch state: the
// effective model-facing definition (AsyncParam injected) and its
// compiled parameter schema for argument validation.
type entry struct {
	tool   Tool
	def    ai.Tool
	schema *jsonschema.Schema
	perm   Permission
}

var registry = map[string]entry{}

// Register adds t to the registry under its Definition().Name, replacing
// any tool already registered under that name. A schema that rejects the
// AsyncParam injection or fails to compile is a programming error and
// panics.
func Register(t Tool) {
	def := t.Definition()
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
	registry[def.Name] = entry{tool: t, def: def, schema: schema, perm: perm}
}

// Lookup returns the tool registered under name.
func Lookup(name string) (Tool, bool) {
	e, ok := registry[name]
	return e.tool, ok
}

// PermissionOf returns the Permission tier of the tool registered under name.
func PermissionOf(name string) (Permission, bool) {
	e, ok := registry[name]
	return e.perm, ok
}

// lookupEntry returns the full registry entry under name.
func lookupEntry(name string) (entry, bool) {
	e, ok := registry[name]
	return e, ok
}

// Names returns the sorted names of every registered tool.
func Names() []string {
	names := make([]string, 0, len(registry))
	for name := range registry {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Definitions returns the model-facing declarations of every registered
// tool — AsyncParam injected — sorted by name so requests are
// deterministic; the result feeds ai.Options.Tools directly. The caller
// must not mutate the schemas.
func Definitions() []ai.Tool {
	names := Names()
	defs := make([]ai.Tool, 0, len(names))
	for _, name := range names {
		defs = append(defs, registry[name].def)
	}
	return defs
}

// injectAsyncParam returns a copy of params whose properties carry the
// reserved AsyncParam boolean. The tool's own maps are never mutated.
func injectAsyncParam(params map[string]any) (map[string]any, error) {
	props, _ := params["properties"].(map[string]any)
	if _, reserved := props[AsyncParam]; reserved {
		return nil, fmt.Errorf("parameter %q is reserved", AsyncParam)
	}
	out := maps.Clone(params)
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
