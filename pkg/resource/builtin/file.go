package builtin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"anyagent/pkg/pathutil"
	"anyagent/pkg/resource"
)

const binaryProbe = 8 << 10

var maxListEntries = 5000

type fileResolver struct{}

func (fileResolver) Type() string { return resource.TypeFile }

func statFilePath(ctx context.Context, rawPath string) (string, os.FileInfo, error) {
	p, err := resolveFilePath(ctx, rawPath)
	if err != nil {
		return "", nil, err
	}
	info, err := os.Stat(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil, fmt.Errorf("%w: %s", resource.ErrNotFound, p)
		}
		return "", nil, fmt.Errorf("file %s: %w", p, err)
	}
	return p, info, nil
}

func (fileResolver) Resolve(ctx context.Context, link resource.Link) (resource.Result, error) {
	p, info, err := statFilePath(ctx, link.Path)
	if err != nil {
		return resource.Result{}, err
	}
	if info.IsDir() {
		return readFileDir(link, p)
	}
	return readFileContent(link, p, info)
}

func (fileResolver) Write(ctx context.Context, link resource.Link, content string) (resource.Result, error) {
	p, err := resolveFilePath(ctx, link.Path)
	if err != nil {
		return resource.Result{}, err
	}
	if info, err := os.Stat(p); err == nil && info.IsDir() {
		return resource.Result{}, fmt.Errorf("file %s: is a directory", p)
	}
	if dir := filepath.Dir(p); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return resource.Result{}, fmt.Errorf("file %s: %w", p, err)
		}
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		return resource.Result{}, fmt.Errorf("file %s: %w", p, err)
	}
	return resource.Result{
		Link:    link,
		Content: fmt.Sprintf("wrote %d bytes to %s", len(content), p),
		Meta: map[string]any{
			"path":  p,
			"bytes": len(content),
		},
	}, nil
}

func (fileResolver) Edit(ctx context.Context, link resource.Link, req resource.EditRequest) (resource.Result, error) {
	if req.Old == "" {
		return resource.Result{}, fmt.Errorf("file: old must not be empty")
	}
	p, info, err := statFilePath(ctx, link.Path)
	if err != nil {
		return resource.Result{}, err
	}
	if info.IsDir() {
		return resource.Result{}, fmt.Errorf("file %s: is a directory", p)
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return resource.Result{}, fmt.Errorf("file %s: %w", p, err)
	}
	s := string(data)
	n := strings.Count(s, req.Old)
	switch {
	case n == 0:
		return resource.Result{}, fmt.Errorf("file %s: old not found", p)
	case n > 1 && !req.All:
		return resource.Result{}, fmt.Errorf("file %s: old matches %d locations; pass all=true to replace every occurrence", p, n)
	}
	mode := info.Mode().Perm()
	if mode == 0 {
		mode = 0o644
	}
	if err := os.WriteFile(p, []byte(strings.ReplaceAll(s, req.Old, req.New)), mode); err != nil {
		return resource.Result{}, fmt.Errorf("file %s: %w", p, err)
	}
	return resource.Result{
		Link:    link,
		Content: fmt.Sprintf("replaced %d occurrence(s) in %s", n, p),
		Meta: map[string]any{
			"path":         p,
			"replacements": n,
		},
	}, nil
}

func resolveFilePath(ctx context.Context, rawPath string) (string, error) {
	if rawPath == "" || strings.IndexByte(rawPath, 0) >= 0 {
		return "", fmt.Errorf("%w: invalid file path %q", resource.ErrInvalidLink, rawPath)
	}
	ws := resource.WorkspaceFrom(ctx)
	if ws == "" {
		return filepath.Clean(rawPath), nil
	}
	resolved, err := pathutil.Contain(ws, rawPath)
	if err != nil {
		switch {
		case errors.Is(err, pathutil.ErrOutsideRoot):
			return "", fmt.Errorf("%w: path %q escapes workspace: %w", resource.ErrInvalidLink, rawPath, err)
		case errors.Is(err, pathutil.ErrInvalidPath), errors.Is(err, pathutil.ErrDanglingSymlink):
			return "", fmt.Errorf("%w: %w", resource.ErrInvalidLink, err)
		default:
			return "", fmt.Errorf("file %s: %w", rawPath, err)
		}
	}
	return resolved, nil
}

func readFileDir(link resource.Link, p string) (resource.Result, error) {
	hidden := link.QueryBool("hidden")
	withMeta := link.QueryBool("meta")
	recursive := link.QueryBool("recursive")
	depth, _, err := link.QueryInt("depth")
	if err != nil {
		return resource.Result{}, err
	}

	var lines []string
	capped := false
	appendEntry := func(relName string, d fs.DirEntry) error {
		if len(lines) == maxListEntries {
			capped = true
			return fs.SkipAll
		}
		name := relName
		if d.IsDir() {
			name += "/"
		}
		line := name
		if withMeta {
			if info, err := d.Info(); err == nil {
				line = fmt.Sprintf("%-11s %10d %s %s",
					info.Mode(), info.Size(), info.ModTime().UTC().Format(time.RFC3339), name)
			}
		}
		lines = append(lines, line)
		return nil
	}

	if recursive {
		err = walkSubtree(p, !hidden, func(_ string, rel string, d fs.DirEntry) error {
			if depth > 0 && len(strings.Split(rel, string(filepath.Separator))) > depth {
				if d.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			return appendEntry(rel, d)
		})
	} else {
		entries, readErr := os.ReadDir(p)
		if readErr != nil {
			return resource.Result{}, fmt.Errorf("file %s: %w", p, readErr)
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
		for _, d := range entries {
			if !hidden && strings.HasPrefix(d.Name(), ".") {
				continue
			}
			if appendEntry(d.Name(), d) != nil {
				break
			}
		}
	}
	if err != nil && !errors.Is(err, fs.SkipAll) {
		return resource.Result{}, fmt.Errorf("file %s: %w", p, err)
	}
	count := len(lines)
	content := "(empty directory)"
	if count > 0 {
		if capped {
			lines = append(lines, fmt.Sprintf("… listing truncated at %d entries", maxListEntries))
		}
		content = strings.Join(lines, "\n")
	}
	return resource.Result{
		Link:    link,
		Content: content,
		Meta: map[string]any{
			"path":    p,
			"kind":    "dir",
			"entries": count,
		},
	}, nil
}

func readFileContent(link resource.Link, p string, info os.FileInfo) (resource.Result, error) {
	offset, hasOffset, err := link.QueryInt("offset")
	if err != nil {
		return resource.Result{}, err
	}
	limit, hasLimit, err := link.QueryInt("limit")
	if err != nil {
		return resource.Result{}, err
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return resource.Result{}, fmt.Errorf("file %s: %w", p, err)
	}
	if looksBinary(data) {
		return resource.Result{}, fmt.Errorf("file %s: binary file", p)
	}

	content := string(data)
	if hasOffset || hasLimit {
		lines := strings.Split(content, "\n")
		start := offset
		if start < 1 {
			start = 1
		}
		if start > len(lines) {
			content = fmt.Sprintf("(offset %d is beyond the last line %d)", offset, len(lines))
		} else {
			end := len(lines)
			if hasLimit && limit < end-(start-1) {
				end = start - 1 + limit
			}
			content = strings.Join(lines[start-1:end], "\n")
		}
	}
	if link.QueryBool("meta") {
		content = fmt.Sprintf("# %s size=%d mode=%s modified=%s\n%s",
			p, info.Size(), info.Mode(), info.ModTime().UTC().Format(time.RFC3339), content)
	}

	return resource.Result{
		Link:    link,
		Content: content,
		Meta: map[string]any{
			"path":     p,
			"kind":     "file",
			"size":     info.Size(),
			"mode":     info.Mode().String(),
			"modified": info.ModTime().UTC().Format(time.RFC3339),
		},
	}, nil
}

func looksBinary(b []byte) bool {
	if len(b) > binaryProbe {
		b = b[:binaryProbe]
	}
	return bytes.IndexByte(b, 0) >= 0
}

func init() { resource.Register(fileResolver{}) }
