package meta

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"anyagent/pkg/ai"
	"anyagent/pkg/resource"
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
		Description: "Page through the full output of a tool result that was " +
			"truncated (its tool_result carried a truncation stub). Pass the " +
			"call_id from the stub; offset/limit select the byte window.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"call_id": str("call_id of the truncated tool_result, from the stub"),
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
	id := a.CallID
	if id == "" {
		return "", fmt.Errorf("expand_tool_result: call_id must not be empty")
	}
	var full string
	if resource.IsLink(id) {
		link, parseErr := resource.Parse(id)
		if parseErr != nil {
			return "", fmt.Errorf("expand_tool_result: %w", parseErr)
		}
		if link.Type != "manifest" {
			return "", fmt.Errorf("expand_tool_result: expected manifest:// link, got %q", link.Type)
		}
		id = strings.TrimPrefix(link.Path, "/")
		if id == "" {
			return "", fmt.Errorf("expand_tool_result: call_id must not be empty")
		}
		link.Query = url.Values{}
		res, resolveErr := resource.ResolveLink(ctx, link)
		if resolveErr != nil {
			if errors.Is(resolveErr, resource.ErrNotFound) {
				return "", fmt.Errorf("expand_tool_result: no stored output for call_id %q (only truncated tool results are stored)", id)
			}
			return "", fmt.Errorf("expand_tool_result: %w", resolveErr)
		}
		if status, _ := res.Meta["status"].(string); status == tools.ManifestRunning {
			return res.Content, nil
		}
		full = res.Content
	} else {
		var ok bool
		full, ok = tools.LoadToolOutput(id)
		if !ok {
			return "", fmt.Errorf("expand_tool_result: no stored output for call_id %q (only truncated tool results are stored)", id)
		}
	}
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
		fmt.Fprintf(&b, "expand_tool_result %s: bytes %d-%d of %d\n", id, a.Offset, end-1, len(full))
	} else {
		fmt.Fprintf(&b, "expand_tool_result %s: offset %d at end of output (total %d bytes)\n", id, a.Offset, len(full))
	}
	b.WriteString(full[a.Offset:end])
	if end < len(full) {
		fmt.Fprintf(&b, "\n[%d bytes remain; call again with offset %d]", len(full)-end, end)
	}
	return b.String(), nil
}

func init() { tools.Register(expandTool{}) }
