package meta

import (
	"context"
	"fmt"
	"net/url"
	"strconv"

	"anyagent/pkg/ai"
	"anyagent/pkg/resource"
	"anyagent/pkg/resource/builtin"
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
				"offset":    num("File reads: 1-based first line to return"),
				"limit":     num("File reads: maximum number of lines to return"),
				"meta":      boolean("Include size, mode, and modification time"),
				"hidden":    boolean("Directory reads: include dot-named entries"),
				"recursive": boolean("Directory reads: walk subdirectories"),
				"depth":     num("Directory reads with recursive: maximum depth below path, 0 = unlimited"),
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
	link, err := resource.Normalize(a.Path, builtin.TypeFile)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", a.Path, err)
	}
	if a.Offset > 0 || a.Limit > 0 || a.Hidden || a.Meta || a.Recursive || a.Depth > 0 {
		if link.Query == nil {
			link.Query = url.Values{}
		}
		if a.Offset > 0 && link.Query.Get("offset") == "" {
			link.Query.Set("offset", strconv.Itoa(a.Offset))
		}
		if a.Limit > 0 && link.Query.Get("limit") == "" {
			link.Query.Set("limit", strconv.Itoa(a.Limit))
		}
		if a.Hidden && link.Query.Get("hidden") == "" {
			link.Query.Set("hidden", "true")
		}
		if a.Meta && link.Query.Get("meta") == "" {
			link.Query.Set("meta", "true")
		}
		if a.Recursive && link.Query.Get("recursive") == "" {
			link.Query.Set("recursive", "true")
		}
		if a.Depth > 0 && link.Query.Get("depth") == "" {
			link.Query.Set("depth", strconv.Itoa(a.Depth))
		}
	}
	res, err := resource.ResolveLink(ctx, link)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", a.Path, err)
	}
	return truncate(res.Content, maxReadOutput), nil
}

func init() { tools.Register(readTool{}) }
