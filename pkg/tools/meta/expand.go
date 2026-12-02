package meta

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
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
		Description: "Page through the full content of a stored tool result or any <type>://<path> resource URI " +
			"(plain call_id defaults to manifest://). Pass the call_id or resource URI; offset/limit select the byte window.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"call_id": str("call_id of a truncated tool_result (defaults to manifest://) or any <type>://<path> resource URI"),
				"offset":  integer("0-based byte offset into the full output (default 0)"),
				"limit":   integer("maximum bytes to return per page (default 4096)"),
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
	link, err := resource.Normalize(a.CallID, resource.TypeManifest)
	if err != nil {
		return "", fmt.Errorf("expand_tool_result: %w", err)
	}
	offset := max(a.Offset, 0)
	limit := a.Limit
	if limit <= 0 {
		limit = defaultExpandPage
	}
	if limit > maxExpandPage {
		limit = maxExpandPage
	}

	label := link.String()
	if link.Type == resource.TypeManifest {
		id := strings.TrimPrefix(link.Path, "/")
		if id == "" {
			return "", fmt.Errorf("expand_tool_result: call_id must not be empty")
		}
		label = id
		link.Query = url.Values{
			"offset": {strconv.Itoa(offset)},
			"limit":  {strconv.Itoa(limit)},
		}
	}

	res, resolveErr := resource.ResolveLink(ctx, link)
	if resolveErr != nil {
		if link.Type == resource.TypeManifest && errors.Is(resolveErr, resource.ErrNotFound) {
			return "", fmt.Errorf("expand_tool_result: no stored output for call_id %q (only truncated tool results are stored)", label)
		}
		return "", fmt.Errorf("expand_tool_result: %w", resolveErr)
	}

	var page string
	var pageOffset, pageEnd, total, remaining int
	if link.Type == resource.TypeManifest {
		if res.Meta["status"] == tools.ManifestRunning {
			return res.Content, nil
		}
		page = res.Content
		pageOffset, _ = res.Meta["offset"].(int)
		pageEnd, _ = res.Meta["end"].(int)
		remaining, _ = res.Meta["remaining"].(int)
		total = pageEnd + remaining
	} else {
		full := res.Content
		pageOffset = min(offset, len(full))
		pageEnd = min(pageOffset+limit, len(full))
		total = len(full)
		remaining = total - pageEnd
		page = full[pageOffset:pageEnd]
	}

	var b strings.Builder
	if pageEnd > pageOffset {
		fmt.Fprintf(&b, "expand_tool_result %s: bytes %d-%d of %d\n", label, pageOffset, pageEnd-1, total)
	} else {
		fmt.Fprintf(&b, "expand_tool_result %s: offset %d at end of output (total %d bytes)\n", label, pageOffset, total)
	}
	b.WriteString(page)
	if remaining > 0 {
		fmt.Fprintf(&b, "\n[%d bytes remain; call again with offset %d]", remaining, pageEnd)
	}
	return b.String(), nil
}

func init() { tools.Register(expandTool{}) }
