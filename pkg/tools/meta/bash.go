package meta

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"time"

	"anyagent/pkg/ai"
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
		Description: "Execute a command with bash and return combined stdout+stderr. " +
			"Non-zero exits are reported in the output as an exit-status line.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"command": str("The bash command to run"),
				"cwd":     str("Working directory for the command; defaults to the process cwd"),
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
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, "bash", "-c", a.Command)
	cmd.Dir = a.Cwd
	out, err := cmd.CombinedOutput()
	if ctx.Err() == context.DeadlineExceeded {
		return "", fmt.Errorf("bash: timed out after %s", timeout)
	}
	output := truncate(string(out), maxBashOutput)
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return output + fmt.Sprintf("\n(exit status %d)", exitErr.ExitCode()), nil
		}
		return output, fmt.Errorf("bash: %w", err)
	}
	return output, nil
}

func init() { tools.Register(bashTool{}) }
