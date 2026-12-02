package meta

import (
	"context"
	"fmt"
	"strconv"

	"anyagent/pkg/ai"
	"anyagent/pkg/resource"
	"anyagent/pkg/tools"
)

type readTool struct{}

type readArgs struct {
	Path      string `json:"path"`
	Offset    int    `json:"offset"`    // files: 1-based first line to return
	Limit     int    `json:"limit"`     // files: max lines to return
	Meta      bool   `json:"meta"`      // include size/mode/mtime
	Hidden    bool   `json:"hidden"`    // directories: include dot-named entries
	Recursive bool   `json:"recursive"` // directories: walk subdirectories
	Depth     int    `json:"depth"`     // recursive only: max levels below path, 0 = unlimited
}

var readDefinition = tools.Definition{
	Tool: ai.Tool{
		Name: "read",
		Description: "Read a <type>://<path> resource URI (e.g. file://, manifest://, agent://, time://); " +
			"plain paths default to file://. " +
			"Files support line ranges via offset/limit. Directories list direct " +
			"children, or the whole subtree with recursive (depth caps levels " +
			"below path, 0 = unlimited). meta includes size/mode/mtime; hidden " +
			"includes dot-named entries in listings.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path":      str("<type>://<path> resource URI or file/directory path (defaults to file://)"),
				"offset":    integer("File reads: 1-based first line to return"),
				"limit":     integer("File reads: maximum number of lines to return"),
				"meta":      boolean("Include size, mode, and modification time"),
				"hidden":    boolean("Directory reads: include dot-named entries"),
				"recursive": boolean("Directory reads: walk subdirectories"),
				"depth":     integer("Directory reads with recursive: maximum depth below path, 0 = unlimited"),
			},
			"required":             []string{"path"},
			"additionalProperties": false,
		},
	},
	Visibility: tools.VisibilityPreinstalled,
	Enabled:    true,
}

func (readTool) Definition() tools.Definition { return readDefinition }
func (readTool) Permission() tools.Permission { return tools.PermRead }

func (readTool) Execute(ctx context.Context, args string) (string, error) {
	var a readArgs
	if err := decode(args, &a); err != nil {
		return "", fmt.Errorf("read: %w", err)
	}
	if a.Path == "" {
		return "", fmt.Errorf("read: path must not be empty")
	}
	link, err := resource.Normalize(a.Path, resource.TypeFile)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", a.Path, err)
	}
	if a.Offset > 0 {
		link.SetQueryDefault("offset", strconv.Itoa(a.Offset))
	}
	if a.Limit > 0 {
		link.SetQueryDefault("limit", strconv.Itoa(a.Limit))
	}
	if a.Hidden {
		link.SetQueryDefault("hidden", "true")
	}
	if a.Meta {
		link.SetQueryDefault("meta", "true")
	}
	if a.Recursive {
		link.SetQueryDefault("recursive", "true")
	}
	if a.Depth > 0 {
		link.SetQueryDefault("depth", strconv.Itoa(a.Depth))
	}
	res, err := resource.ResolveLink(ctx, link)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", a.Path, err)
	}
	return truncate(res.Content, maxReadOutput), nil
}

func init() { tools.Register(readTool{}) }
