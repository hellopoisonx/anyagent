package meta

import (
	"context"
	"fmt"

	"anyagent/pkg/ai"
	"anyagent/pkg/resource"
	"anyagent/pkg/resource/builtin"
	"anyagent/pkg/tools"
)

type grepTool struct{}

type grepArgs struct {
	Pattern    string `json:"pattern"` // Go regexp
	Path       string `json:"path"`    // file or directory, default "."
	IgnoreCase bool   `json:"ignore_case"`
	Hidden     bool   `json:"hidden"`  // include dot-named entries under a directory
	Include    string `json:"include"` // directory reads: glob filter on base name, e.g. *.go
}

var grepDefinition = tools.Definition{
	Tool: ai.Tool{
		Name: "grep",
		Description: "Search content in a <type>://<path> resource URI (e.g. file://, manifest://, agent://; " +
			"plain paths default to file://, empty defaults to file://.) with a Go regular expression, " +
			"printing target:line:text for each match. For file:// trees, binary files and files above " +
			"16 MiB are skipped, and dot-named entries are skipped unless hidden.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"pattern":     str("Go regular expression to match"),
				"path":        str("<type>://<path> resource URI or file/directory path to search (defaults to file://.)"),
				"ignore_case": boolean("Case-insensitive matching"),
				"hidden":      boolean("Include dot-named entries under a directory"),
				"include":     str("Directory reads: only search files whose base name matches this glob, e.g. *.go"),
			},
			"required":             []string{"pattern"},
			"additionalProperties": false,
		},
	},
	Visibility: tools.VisibilityPreinstalled,
	Enabled:    true,
}

func (grepTool) Definition() tools.Definition { return grepDefinition }
func (grepTool) Permission() tools.Permission { return tools.PermRead }

func (grepTool) Execute(ctx context.Context, args string) (string, error) {
	var a grepArgs
	if err := decode(args, &a); err != nil {
		return "", fmt.Errorf("grep: %w", err)
	}
	if a.Pattern == "" {
		return "", fmt.Errorf("grep: pattern must not be empty")
	}
	if a.Path == "" {
		a.Path = "."
	}
	link, err := resource.Normalize(a.Path, builtin.TypeFile)
	if err != nil {
		return "", fmt.Errorf("grep %s: %w", a.Path, err)
	}
	res, err := resource.GrepLink(ctx, link, resource.GrepRequest{
		Pattern:    a.Pattern,
		IgnoreCase: a.IgnoreCase,
		Hidden:     a.Hidden,
		Include:    a.Include,
	})
	if err != nil {
		return "", fmt.Errorf("grep %s: %w", a.Path, err)
	}
	return res.Content, nil
}

func init() { tools.Register(grepTool{}) }
