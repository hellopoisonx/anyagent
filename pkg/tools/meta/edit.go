package meta

import (
	"context"
	"fmt"
	"os"
	"strings"

	"anyagent/pkg/ai"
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
		Description: "Replace an exact substring in a file. The old text must " +
			"match exactly one occurrence unless all is true; empty old is an error.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path": str("File path to edit"),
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
	data, err := os.ReadFile(a.Path)
	if err != nil {
		return "", fmt.Errorf("edit %s: %w", a.Path, err)
	}
	s := string(data)
	n := strings.Count(s, a.Old)
	switch {
	case n == 0:
		return "", fmt.Errorf("edit %s: old not found", a.Path)
	case n > 1 && !a.All:
		return "", fmt.Errorf("edit %s: old matches %d locations; pass all=true to replace every occurrence", a.Path, n)
	}
	if err := os.WriteFile(a.Path, []byte(strings.ReplaceAll(s, a.Old, a.New)), 0o644); err != nil {
		return "", fmt.Errorf("edit %s: %w", a.Path, err)
	}
	return fmt.Sprintf("replaced %d occurrence(s) in %s", n, a.Path), nil
}

func init() { tools.Register(editTool{}) }
