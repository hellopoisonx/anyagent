package meta

import (
	"context"
	"fmt"

	"anyagent/pkg/ai"
	"anyagent/pkg/resource"
	"anyagent/pkg/resource/builtin"
	"anyagent/pkg/tools"
)

type editTool struct{}

type editArgs struct {
	Path string `json:"path"`
	Old  string `json:"old"`
	New  string `json:"new"`
	All  bool   `json:"all"` // replace every occurrence instead of exactly one
}

var editDefinition = tools.Definition{
	Tool: ai.Tool{
		Name: "edit",
		Description: "Replace an exact substring in an editable <type>://<path> resource URI (plain paths default to file://). " +
			"The old text must match exactly one occurrence unless all is true; empty old is an error.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path": str("Editable <type>://<path> resource URI or file path (defaults to file://)"),
				"old":  str("Exact text to replace; must identify the change uniquely"),
				"new":  str("Replacement text"),
				"all":  boolean("Replace every occurrence of old instead of exactly one"),
			},
			"required":             []string{"path", "old", "new"},
			"additionalProperties": false,
		},
	},
	Visibility: tools.VisibilityPreinstalled,
	Enabled:    true,
}

func (editTool) Definition() tools.Definition { return editDefinition }
func (editTool) Permission() tools.Permission { return tools.PermWrite }

func (editTool) Execute(ctx context.Context, args string) (string, error) {
	var a editArgs
	if err := decode(args, &a); err != nil {
		return "", fmt.Errorf("edit: %w", err)
	}
	if a.Path == "" {
		return "", fmt.Errorf("edit: path must not be empty")
	}
	if a.Old == "" {
		return "", fmt.Errorf("edit: old must not be empty")
	}
	link, err := resource.Normalize(a.Path, builtin.TypeFile)
	if err != nil {
		return "", fmt.Errorf("edit %s: %w", a.Path, err)
	}
	res, err := resource.EditLink(ctx, link, resource.EditRequest{
		Old: a.Old,
		New: a.New,
		All: a.All,
	})
	if err != nil {
		return "", fmt.Errorf("edit %s: %w", a.Path, err)
	}
	return res.Content, nil
}

func init() { tools.Register(editTool{}) }
