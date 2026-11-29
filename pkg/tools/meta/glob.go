package meta

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"anyagent/pkg/ai"
	"anyagent/pkg/tools"
)

type globTool struct{}

type globArgs struct {
	Pattern string `json:"pattern"` // slash-separated; ** spans directory levels
	Path    string `json:"path"`    // base directory, default "."
	Hidden  bool   `json:"hidden"`  // include dot-named entries
}

var globDefinition = tools.Definition{
	Tool: ai.Tool{
		Name: "glob",
		Description: "Match files by glob pattern relative to path. Supports " +
			"*, ?, [class] within one segment and ** spanning zero or more " +
			"segments, e.g. **/*.go. Dot-named entries are skipped unless hidden " +
			"or named literally in the pattern.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"pattern": str("Glob pattern relative to path, e.g. pkg/**/*.go or *.md"),
				"path":    str("Base directory for matching, defaults to the process cwd"),
				"hidden":  boolean("Include dot-named entries"),
			},
			"required":             []string{"pattern"},
			"additionalProperties": false,
		},
	},
	Visibility: tools.VisibilityPreinstalled,
	Enabled:    true,
}

func (globTool) Definition() tools.Definition { return globDefinition }
func (globTool) Permission() tools.Permission { return tools.PermRead }

func (globTool) Execute(ctx context.Context, args string) (string, error) {
	var a globArgs
	if err := decode(args, &a); err != nil {
		return "", fmt.Errorf("glob: %w", err)
	}
	a.Pattern = strings.TrimPrefix(a.Pattern, "/")
	if a.Pattern == "" {
		return "", fmt.Errorf("glob: pattern must not be empty")
	}
	if a.Path == "" {
		a.Path = "."
	}
	if _, err := os.Stat(a.Path); err != nil {
		return "", fmt.Errorf("glob %s: %w", a.Path, err)
	}

	pats := strings.Split(a.Pattern, "/")
	var matches []string
	capped := false
	err := filepath.WalkDir(a.Path, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if p != a.Path && d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return err
		}
		if p == a.Path {
			return nil
		}
		rel, err := filepath.Rel(a.Path, p)
		if err != nil {
			return err
		}
		parts := strings.Split(rel, string(filepath.Separator))
		// Prune dot-named entries the pattern only reaches via wildcards;
		// a literal dot segment in the pattern still matches explicitly.
		if !a.Hidden && strings.HasPrefix(d.Name(), ".") && wildcardAt(pats, len(parts)-1) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if matchSegments(pats, parts) {
			if len(matches) == maxGlobMatches {
				capped = true
				return fs.SkipAll
			}
			matches = append(matches, filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil {
		return "", fmt.Errorf("glob %s: %w", a.Path, err)
	}
	if len(matches) == 0 {
		return "(no matches)", nil
	}
	if capped {
		matches = append(matches, fmt.Sprintf("… results truncated at %d entries", maxGlobMatches))
	}
	return strings.Join(matches, "\n"), nil
}

// wildcardAt reports whether the pattern segment that would consume path
// depth i (0-based below the base) contains wildcards, treating an
// out-of-range or ** segment as wildcard.
func wildcardAt(pats []string, i int) bool {
	if i >= len(pats) || pats[i] == "**" {
		return true
	}
	return strings.ContainsAny(pats[i], "*?[")
}

// matchSegments reports whether the slash-separated pattern segments
// match the path segments. ** matches zero or more segments; each other
// segment is matched with path.Match (*, ?, [class] within one segment).
func matchSegments(pats, parts []string) bool {
	switch {
	case len(pats) == 0:
		return len(parts) == 0
	case pats[0] == "**":
		for skip := 0; skip <= len(parts); skip++ {
			if matchSegments(pats[1:], parts[skip:]) {
				return true
			}
		}
		return false
	case len(parts) == 0:
		return false
	}
	ok, err := path.Match(pats[0], parts[0])
	return ok && err == nil && matchSegments(pats[1:], parts[1:])
}

func init() { tools.Register(globTool{}) }
