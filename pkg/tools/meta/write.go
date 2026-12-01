package meta

import (
	"context"
	"fmt"

	"anyagent/pkg/ai"
	"anyagent/pkg/resource"
	"anyagent/pkg/resource/builtin"
	"anyagent/pkg/tools"
)

type writeTool struct{}

type writeArgs struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

var writeDefinition = tools.Definition{
	Tool: ai.Tool{
		Name:        "write",
		Description: "Write or deliver content to a writable <type>://<path> resource URI (e.g. file://, agent://, time://); plain paths default to file://.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path":    str("Writable <type>://<path> resource URI or file path (defaults to file://)"),
				"content": str("Content to write or deliver"),
			},
			"required":             []string{"path", "content"},
			"additionalProperties": false,
		},
	},
	Visibility: tools.VisibilityPreinstalled,
	Enabled:    true,
}

func (writeTool) Definition() tools.Definition { return writeDefinition }
func (writeTool) Permission() tools.Permission { return tools.PermWrite }

func (writeTool) Execute(ctx context.Context, args string) (string, error) {
	var a writeArgs
	if err := decode(args, &a); err != nil {
		return "", fmt.Errorf("write: %w", err)
	}
	if a.Path == "" {
		return "", fmt.Errorf("write: path must not be empty")
	}
	link, err := resource.Normalize(a.Path, builtin.TypeFile)
	if err != nil {
		return "", fmt.Errorf("write %s: %w", a.Path, err)
	}
	res, err := resource.WriteLink(ctx, link, a.Content)
	if err != nil {
		return "", fmt.Errorf("write %s: %w", a.Path, err)
	}
	return res.Content, nil
}

func init() { tools.Register(writeTool{}) }
