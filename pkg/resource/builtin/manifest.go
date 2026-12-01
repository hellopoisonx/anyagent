package builtin

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"time"

	"anyagent/pkg/resource"
	"anyagent/pkg/tools"
)

const TypeManifest = "manifest"

type manifestResolver struct{}

func (manifestResolver) Type() string { return TypeManifest }

func (manifestResolver) Resolve(_ context.Context, link resource.Link) (resource.Result, error) {
	id := strings.TrimPrefix(link.Path, "/")
	if id == "" {
		return resource.Result{}, fmt.Errorf("%w: empty manifest id in %q", resource.ErrInvalidLink, link.Raw)
	}
	m, ok := tools.LoadManifest(id)
	if !ok {
		return resource.Result{}, fmt.Errorf("%w: manifest %q", resource.ErrNotFound, id)
	}

	offset, hasOffset, err := parseNonNegInt(link.Query.Get("offset"))
	if err != nil {
		return resource.Result{}, fmt.Errorf("%w: offset: %v", resource.ErrInvalidLink, err)
	}
	limit, hasLimit, err := parseNonNegInt(link.Query.Get("limit"))
	if err != nil {
		return resource.Result{}, fmt.Errorf("%w: limit: %v", resource.ErrInvalidLink, err)
	}

	meta := map[string]any{
		"id":           m.ID,
		"callID":       m.CallID,
		"invocationID": m.InvocationID,
		"tool":         m.Tool,
		"status":       m.Status,
		"totalBytes":   m.TotalBytes,
		"truncated":    m.Truncated,
		"updatedAt":    m.UpdatedAt.UTC().Format(time.RFC3339),
	}

	if m.Status == tools.ManifestRunning {
		return resource.Result{
			Link:    link,
			Content: fmt.Sprintf("manifest %s (%s): status=%s", m.ID, m.Tool, m.Status),
			Meta:    meta,
		}, nil
	}
	content := m.Output
	if hasOffset || hasLimit {
		if offset > len(content) {
			offset = len(content)
		}
		end := len(content)
		if hasLimit && limit < end-offset {
			end = offset + limit
		}
		content = content[offset:end]
		meta["offset"] = offset
		meta["end"] = end
		meta["remaining"] = len(m.Output) - end
	}

	return resource.Result{
		Link:    link,
		Content: content,
		Meta:    meta,
	}, nil
}

func (r manifestResolver) Grep(ctx context.Context, link resource.Link, req resource.GrepRequest) (resource.Result, error) {
	re, err := compileGrepRegexp(req)
	if err != nil {
		return resource.Result{}, err
	}
	res, err := r.Resolve(ctx, link)
	if err != nil {
		return resource.Result{}, err
	}
	if status, _ := res.Meta["status"].(string); status == tools.ManifestRunning {
		return res, nil
	}
	var matches []string
	capped := false
	if err := scanGrepLines(link.String(), []byte(res.Content), re, &matches, &capped); err != nil && !errors.Is(err, fs.SkipAll) {
		return resource.Result{}, fmt.Errorf("manifest %s: %w", link.Path, err)
	}
	return formatGrepResult(link, matches, capped, res.Meta), nil
}

func parseNonNegInt(raw string) (int, bool, error) {
	if raw == "" {
		return 0, false, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		return 0, false, fmt.Errorf("expected non-negative integer, got %q", raw)
	}
	return v, true, nil
}

func init() { resource.Register(manifestResolver{}) }
