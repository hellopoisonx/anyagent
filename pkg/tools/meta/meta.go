// Package meta provides the built-in agent tools — bash, read, write,
// edit, glob, grep, and expand_tool_result (paging through stored
// truncated outputs) — covering shell execution, filesystem
// inspection/mutation, and oversized-result recovery. Each tool registers
// itself with the tools registry on import.
package meta

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// Output caps keep a single tool result from flooding the model context.
const (
	maxBashOutput  = 64 << 10  // bash combined output
	maxReadOutput  = 256 << 10 // file content
	maxListEntries = 5000      // read directory listings
	maxGlobMatches = 5000      // glob results
	maxGrepMatches = 500       // grep match lines
	binaryProbe    = 8 << 10   // NUL probe window for binary detection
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

// looksBinary reports whether b likely holds binary data (a NUL byte
// within the probe window).
func looksBinary(b []byte) bool {
	if len(b) > binaryProbe {
		b = b[:binaryProbe]
	}
	return bytes.IndexByte(b, 0) >= 0
}

// walkTree visits every entry under root (root itself excluded), pruning
// dot-named directories and skipping dot-named files unless hidden. fn
// receives the cleaned path and the root-relative path split into
// segments. Returning fs.SkipDir from fn prunes a directory's contents;
// fs.SkipAll aborts the walk. Unreadable directories are skipped rather
// than failing the whole walk.
func walkTree(root string, hidden bool, fn func(path string, rel []string, d fs.DirEntry) error) error {
	_, err := os.Stat(root)
	if err != nil {
		return err
	}
	return filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if p != root && d != nil && d.IsDir() {
				return fs.SkipDir // unreadable directory: prune, don't abort
			}
			return err
		}
		if p == root {
			return nil
		}
		if !hidden && strings.HasPrefix(d.Name(), ".") {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		rel, relErr := filepath.Rel(root, p)
		if relErr != nil {
			return relErr
		}
		return fn(p, strings.Split(rel, string(filepath.Separator)), d)
	})
}

// schema helpers keep tool parameter tables declarative.

func str(desc string) map[string]any {
	return map[string]any{"type": "string", "description": desc}
}

func num(desc string) map[string]any {
	return map[string]any{"type": "number", "description": desc}
}

func boolean(desc string) map[string]any {
	return map[string]any{"type": "boolean", "description": desc}
}
