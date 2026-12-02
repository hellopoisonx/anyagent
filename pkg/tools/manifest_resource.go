package tools

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"regexp"
	"strings"
	"time"

	"anyagent/pkg/resource"
)

const maxManifestGrepMatches = 500

// ManifestPage is a typed byte-range slice of a stored Manifest.
type ManifestPage struct {
	Manifest  Manifest
	Content   string
	Offset    int
	End       int
	Total     int
	Remaining int
}

// ReadManifestPage loads manifest id from ctx's scope and slices its output to
// [offset, offset+limit). A negative limit returns through the end of the
// output. Running manifests return their status summary with zero byte bounds.
func ReadManifestPage(ctx context.Context, id string, offset, limit int) (ManifestPage, error) {
	if id == "" {
		return ManifestPage{}, fmt.Errorf("%w: empty manifest id", resource.ErrInvalidLink)
	}
	m, ok := LoadManifestContext(ctx, id)
	if !ok {
		return ManifestPage{}, fmt.Errorf("%w: manifest %q", resource.ErrNotFound, id)
	}
	if m.Status == ManifestRunning {
		return ManifestPage{
			Manifest: m,
			Content:  fmt.Sprintf("manifest %s (%s): status=%s", m.ID, m.Tool, m.Status),
		}, nil
	}
	if offset < 0 {
		offset = 0
	}
	total := len(m.Output)
	if offset > total {
		offset = total
	}
	end := total
	if limit >= 0 && limit < end-offset {
		end = offset + limit
	}
	return ManifestPage{
		Manifest:  m,
		Content:   m.Output[offset:end],
		Offset:    offset,
		End:       end,
		Total:     total,
		Remaining: total - end,
	}, nil
}

type manifestResolver struct{}

func (manifestResolver) Type() string { return resource.TypeManifest }

func (manifestResolver) resolveManifest(ctx context.Context, link resource.Link) (Manifest, resource.Result, error) {
	id := strings.TrimPrefix(link.Path, "/")
	if id == "" {
		return Manifest{}, resource.Result{}, fmt.Errorf("%w: empty manifest id in %q", resource.ErrInvalidLink, link.Raw)
	}
	offset, hasOffset, err := link.QueryInt("offset")
	if err != nil {
		return Manifest{}, resource.Result{}, err
	}
	limit, hasLimit, err := link.QueryInt("limit")
	if err != nil {
		return Manifest{}, resource.Result{}, err
	}
	reqLimit := -1
	if hasLimit {
		reqLimit = limit
	}
	page, err := ReadManifestPage(ctx, id, offset, reqLimit)
	if err != nil {
		return Manifest{}, resource.Result{}, err
	}
	m := page.Manifest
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
	if m.Status != ManifestRunning && (hasOffset || hasLimit) {
		meta["offset"] = page.Offset
		meta["end"] = page.End
		meta["remaining"] = page.Remaining
	}
	return m, resource.Result{
		Link:    link,
		Content: page.Content,
		Meta:    meta,
	}, nil
}

func (r manifestResolver) Resolve(ctx context.Context, link resource.Link) (resource.Result, error) {
	_, res, err := r.resolveManifest(ctx, link)
	return res, err
}

func (r manifestResolver) Grep(ctx context.Context, link resource.Link, req resource.GrepRequest) (resource.Result, error) {
	if req.Pattern == "" {
		return resource.Result{}, fmt.Errorf("grep: pattern must not be empty")
	}
	expr := req.Pattern
	if req.IgnoreCase {
		expr = "(?i)" + expr
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		return resource.Result{}, fmt.Errorf("grep: %w", err)
	}
	m, res, err := r.resolveManifest(ctx, link)
	if err != nil {
		return resource.Result{}, err
	}
	if m.Status == ManifestRunning {
		return res, nil
	}
	return grepManifestContent(link, res.Content, re, res.Meta)
}

func grepManifestContent(link resource.Link, content string, re *regexp.Regexp, meta map[string]any) (resource.Result, error) {
	var matches []string
	capped := false
	sc := bufio.NewScanner(bytes.NewReader([]byte(content)))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	display := link.String()
	lineno := 0
	for sc.Scan() {
		lineno++
		if re.Match(sc.Bytes()) {
			matches = append(matches, fmt.Sprintf("%s:%d:%s", display, lineno, sc.Text()))
			if len(matches) == maxManifestGrepMatches {
				capped = true
				break
			}
		}
	}
	if err := sc.Err(); err != nil {
		return resource.Result{}, fmt.Errorf("%s %s: %w", link.Type, link.Path, err)
	}
	if meta == nil {
		meta = map[string]any{}
	}
	meta["matches"] = len(matches)
	if len(matches) == 0 {
		return resource.Result{Link: link, Content: "(no matches)", Meta: meta}, nil
	}
	if capped {
		matches = append(matches, fmt.Sprintf("… results truncated at %d matches", maxManifestGrepMatches))
	}
	return resource.Result{Link: link, Content: strings.Join(matches, "\n"), Meta: meta}, nil
}

func init() { resource.Register(manifestResolver{}) }
