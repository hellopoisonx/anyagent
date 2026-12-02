// Package meta provides the built-in agent tools — bash, read, write,
// edit, glob, grep, and expand_tool_result (paging through stored
// truncated outputs) — covering shell execution, filesystem
// inspection/mutation, and oversized-result recovery. Each tool registers
// itself with the tools registry on import.
package meta

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Output caps keep a single tool result from flooding the model context.
const (
	maxBashOutput = 64 << 10  // bash combined output
	maxReadOutput = 256 << 10 // resolved read content
)

// decode unmarshals the model-produced JSON arguments into v, rejecting
// unknown fields so schema drift surfaces as an error instead of
// silently ignoring the field.
func decode(args string, v any) error {
	dec := json.NewDecoder(strings.NewReader(args))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("invalid arguments: %w", err)
	}
	return nil
}

// truncate shortens s to max bytes, appending a notice when cut.
func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "\n… output truncated"
}

// schema helpers keep tool parameter tables declarative.

func str(desc string) map[string]any {
	return map[string]any{"type": "string", "description": desc}
}

func num(desc string) map[string]any {
	return map[string]any{"type": "number", "description": desc}
}

func integer(desc string) map[string]any {
	return map[string]any{"type": "integer", "description": desc}
}

func boolean(desc string) map[string]any {
	return map[string]any{"type": "boolean", "description": desc}
}
