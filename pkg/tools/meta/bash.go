package meta

import (
	"context"
	"fmt"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/resource"
	"anyagent/pkg/resource/builtin"
	"anyagent/pkg/tools"
)

const (
	bashDefaultTimeout = 60 * time.Second
	bashMaxTimeout     = time.Hour
)

type bashTool struct{}

type bashArgs struct {
	Command string  `json:"command"`
	Cwd     string  `json:"cwd"`     // empty → inherit process cwd
	Timeout float64 `json:"timeout"` // seconds; 0 → default 60, cap 3600
}

var bashDefinition = tools.Definition{
	Tool: ai.Tool{
		Name: "bash",
		Description: "Execute a command on a <type>://<path> execution resource URI (plain cwd defaults to file://, empty defaults to file://.) " +
			"and return combined stdout+stderr. Non-zero exits are reported in the output as an exit-status line.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"command": str("The bash command to run"),
				"cwd":     str("Execution target <type>://<path> resource URI or working directory (defaults to file://.)"),
				"timeout": num("Timeout in seconds; default 60, maximum 3600"),
			},
			"required":             []string{"command"},
			"additionalProperties": false,
		},
	},
	Visibility: tools.VisibilityPreinstalled,
	Enabled:    true,
}

func (bashTool) Definition() tools.Definition { return bashDefinition }
func (bashTool) Permission() tools.Permission { return tools.PermExec }

func (bashTool) Execute(ctx context.Context, args string) (string, error) {
	var a bashArgs
	if err := decode(args, &a); err != nil {
		return "", fmt.Errorf("bash: %w", err)
	}
	if a.Command == "" {
		return "", fmt.Errorf("bash: command must not be empty")
	}
	timeout := bashDefaultTimeout
	if a.Timeout > 0 {
		timeout = time.Duration(a.Timeout * float64(time.Second))
		if timeout > bashMaxTimeout {
			timeout = bashMaxTimeout
		}
	}
	target := a.Cwd
	if target == "" {
		target = "."
	}
	link, err := resource.Normalize(target, builtin.TypeFile)
	if err != nil {
		return "", fmt.Errorf("bash %s: %w", target, err)
	}
	res, err := resource.ExecLink(ctx, link, resource.ExecRequest{
		Command: a.Command,
		Timeout: timeout,
	})
	if err != nil {
		return "", fmt.Errorf("bash: %w", err)
	}
	return truncate(res.Content, maxBashOutput), nil
}

func init() { tools.Register(bashTool{}) }
