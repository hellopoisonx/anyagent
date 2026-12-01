package meta

import (
	"context"
	"fmt"
	"strings"

	"anyagent/pkg/ai"
	"anyagent/pkg/resource"
	"anyagent/pkg/resource/builtin"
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
		Description: "Match entries by glob pattern relative to a <type>://<path> resource URI " +
			"(plain paths default to file://, empty defaults to file://.). Supports " +
			"*, ?, [class] within one segment and ** spanning zero or more " +
			"segments, e.g. **/*.go. Dot-named entries are skipped unless hidden " +
			"or named literally in the pattern.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"pattern": str("Glob pattern relative to path, e.g. pkg/**/*.go or *.md"),
				"path":    str("Base <type>://<path> resource URI or directory path (defaults to file://.)"),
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
	link, err := resource.Normalize(a.Path, builtin.TypeFile)
	if err != nil {
		return "", fmt.Errorf("glob %s: %w", a.Path, err)
	}
	res, err := resource.GlobLink(ctx, link, resource.GlobRequest{
		Pattern: a.Pattern,
		Hidden:  a.Hidden,
	})
	if err != nil {
		return "", fmt.Errorf("glob %s: %w", a.Path, err)
	}
	return res.Content, nil
}

func init() { tools.Register(globTool{}) }
