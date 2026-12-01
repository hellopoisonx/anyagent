package meta

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"anyagent/pkg/ai"
	"anyagent/pkg/resource"
	"anyagent/pkg/resource/builtin"
	"anyagent/pkg/tools"
)

// Page bounds for expand_tool_result: the default page matches the view
// limit granularity; the cap keeps one page from re-flooding the context.
const (
	defaultExpandPage = 4096
	maxExpandPage     = 16384
)

type expandTool struct{}

type expandArgs struct {
	CallID string `json:"call_id"`
	Offset int    `json:"offset"` // 0-based byte offset into the stored output
	Limit  int    `json:"limit"`  // max bytes per page, default 4096
}

var expandDefinition = tools.Definition{
	Tool: ai.Tool{
		Name: "expand_tool_result",
		Description: "Page through the full content of a stored tool result or any <type>://<path> resource URI " +
			"(plain call_id defaults to manifest://). Pass the call_id or resource URI; offset/limit select the byte window.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"call_id": str("call_id of a truncated tool_result (defaults to manifest://) or any <type>://<path> resource URI"),
				"offset":  num("0-based byte offset into the full output (default 0)"),
				"limit":   num("maximum bytes to return per page (default 4096)"),
			},
			"required":             []string{"call_id"},
			"additionalProperties": false,
		},
	},
	Visibility: tools.VisibilityPreinstalled,
	Enabled:    true,
}

func (expandTool) Definition() tools.Definition { return expandDefinition }
func (expandTool) Permission() tools.Permission { return tools.PermRead }

func (expandTool) Execute(ctx context.Context, args string) (string, error) {
	var a expandArgs
	if err := decode(args, &a); err != nil {
		return "", fmt.Errorf("expand_tool_result: %w", err)
	}
	if a.CallID == "" {
		return "", fmt.Errorf("expand_tool_result: call_id must not be empty")
	}
	link, err := resource.Normalize(a.CallID, builtin.TypeManifest)
	if err != nil {
		return "", fmt.Errorf("expand_tool_result: %w", err)
	}
	label := link.String()
	if link.Type == builtin.TypeManifest {
		id := strings.TrimPrefix(link.Path, "/")
		if id == "" {
			return "", fmt.Errorf("expand_tool_result: call_id must not be empty")
		}
		label = id
		link.Query = url.Values{}
	}
	res, resolveErr := resource.ResolveLink(ctx, link)
	if resolveErr != nil {
		if link.Type == builtin.TypeManifest && errors.Is(resolveErr, resource.ErrNotFound) {
			return "", fmt.Errorf("expand_tool_result: no stored output for call_id %q (only truncated tool results are stored)", label)
		}
		return "", fmt.Errorf("expand_tool_result: %w", resolveErr)
	}
	if link.Type == builtin.TypeManifest {
		if status, _ := res.Meta["status"].(string); status == tools.ManifestRunning {
			return res.Content, nil
		}
	}
	full := res.Content
	if a.Offset < 0 {
		a.Offset = 0
	}
	limit := a.Limit
	if limit <= 0 {
		limit = defaultExpandPage
	}
	if limit > maxExpandPage {
		limit = maxExpandPage
	}
	if a.Offset > len(full) {
		a.Offset = len(full)
	}
	end := a.Offset + limit
	if end > len(full) {
		end = len(full)
	}
	var b strings.Builder
	if end > a.Offset {
		fmt.Fprintf(&b, "expand_tool_result %s: bytes %d-%d of %d\n", label, a.Offset, end-1, len(full))
	} else {
		fmt.Fprintf(&b, "expand_tool_result %s: offset %d at end of output (total %d bytes)\n", label, a.Offset, len(full))
	}
	b.WriteString(full[a.Offset:end])
	if end < len(full) {
		fmt.Fprintf(&b, "\n[%d bytes remain; call again with offset %d]", len(full)-end, end)
	}
	return b.String(), nil
}

func init() { tools.Register(expandTool{}) }
