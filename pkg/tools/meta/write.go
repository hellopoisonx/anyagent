package meta

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"anyagent/pkg/ai"
	"anyagent/pkg/resource"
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
		Description: "Create or overwrite a file, or deliver content to a writable <type>://<path> resource link (e.g. file://, agent://, time://).",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path":    str("File path or writable <type>://<path> resource link"),
				"content": str("Full file content"),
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
	if resource.IsLink(a.Path) {
		res, err := resource.Write(ctx, a.Path, a.Content)
		if err != nil {
			return "", fmt.Errorf("write %s: %w", a.Path, err)
		}
		return res.Content, nil
	}
	if info, err := os.Stat(a.Path); err == nil && info.IsDir() {
		return "", fmt.Errorf("write %s: is a directory", a.Path)
	}
	if dir := filepath.Dir(a.Path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return "", fmt.Errorf("write %s: %w", a.Path, err)
		}
	}
	if err := os.WriteFile(a.Path, []byte(a.Content), 0o644); err != nil {
		return "", fmt.Errorf("write %s: %w", a.Path, err)
	}
	return fmt.Sprintf("wrote %d bytes to %s", len(a.Content), a.Path), nil
}

func init() { tools.Register(writeTool{}) }
