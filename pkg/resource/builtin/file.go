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

	"anyagent/pkg/resource"
)

const (
	TypeFile       = "file"
	binaryProbe    = 8 << 10
	maxListEntries = 5000
)

type fileResolver struct{}

func (fileResolver) Type() string { return TypeFile }

func (fileResolver) Resolve(ctx context.Context, link resource.Link) (resource.Result, error) {
	p, err := resolveFilePath(ctx, link.Path, false)
	if err != nil {
		return resource.Result{}, err
	}
	info, err := os.Stat(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return resource.Result{}, fmt.Errorf("%w: %s", resource.ErrNotFound, p)
		}
		return resource.Result{}, fmt.Errorf("file %s: %w", p, err)
	}
	if info.IsDir() {
		return readFileDir(link, p)
	}
	return readFileContent(link, p, info)
}

func (fileResolver) Write(ctx context.Context, link resource.Link, content string) (resource.Result, error) {
	p, err := resolveFilePath(ctx, link.Path, true)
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

func resolveFilePath(ctx context.Context, rawPath string, forWrite bool) (string, error) {
	if rawPath == "" || strings.IndexByte(rawPath, 0) >= 0 {
		return "", fmt.Errorf("%w: invalid file path %q", resource.ErrInvalidLink, rawPath)
	}
	ws := resource.WorkspaceFrom(ctx)
	if ws == "" {
		return filepath.Clean(rawPath), nil
	}
	absWS, err := filepath.Abs(ws)
	if err != nil {
		return "", fmt.Errorf("file: resolve workspace %q: %w", ws, err)
	}
	if realWS, err := filepath.EvalSymlinks(absWS); err == nil {
		absWS = realWS
	}

	var candidate string
	if filepath.IsAbs(rawPath) {
		candidate = filepath.Clean(rawPath)
	} else {
		candidate = filepath.Clean(filepath.Join(absWS, rawPath))
	}
	if !withinBase(absWS, candidate) {
		return "", fmt.Errorf("%w: path %q escapes workspace %q", resource.ErrInvalidLink, rawPath, absWS)
	}

	realCandidate, err := evalPathOrAncestor(candidate, forWrite)
	if err != nil {
		return "", err
	}
	if !withinBase(absWS, realCandidate) {
		return "", fmt.Errorf("%w: path %q escapes workspace %q via symlink", resource.ErrInvalidLink, rawPath, absWS)
	}
	return candidate, nil
}

func withinBase(base, target string) bool {
	rel, err := filepath.Rel(base, target)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

func evalPathOrAncestor(p string, forWrite bool) (string, error) {
	realPath, err := filepath.EvalSymlinks(p)
	if err == nil {
		return realPath, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if !forWrite {
		return p, nil
	}
	curr := filepath.Dir(p)
	var tail []string
	tail = append(tail, filepath.Base(p))
	for {
		resolved, err := filepath.EvalSymlinks(curr)
		if err == nil {
			parts := append([]string{resolved}, tail...)
			for i, j := 1, len(parts)-1; i < j; i, j = i+1, j-1 {
				parts[i], parts[j] = parts[j], parts[i]
			}
			return filepath.Join(parts...), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(curr)
		if parent == curr {
			return p, nil
		}
		tail = append(tail, filepath.Base(curr))
		curr = parent
	}
}

func readFileDir(link resource.Link, p string) (resource.Result, error) {
	hidden := link.Query.Get("hidden") == "true"
	withMeta := link.Query.Get("meta") == "true"
	recursive := link.Query.Get("recursive") == "true"
	depth, _, err := parseNonNegInt(link.Query.Get("depth"))
	if err != nil {
		return resource.Result{}, fmt.Errorf("%w: depth: %v", resource.ErrInvalidLink, err)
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
		err = filepath.WalkDir(p, func(cur string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				if cur != p && d != nil && d.IsDir() {
					return fs.SkipDir
				}
				return walkErr
			}
			if cur == p {
				return nil
			}
			if !hidden && strings.HasPrefix(d.Name(), ".") {
				if d.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			rel, relErr := filepath.Rel(p, cur)
			if relErr != nil {
				return relErr
			}
			segs := strings.Split(rel, string(filepath.Separator))
			if depth > 0 && len(segs) > depth {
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
	if err != nil {
		return resource.Result{}, fmt.Errorf("file %s: %w", p, err)
	}
	content := "(empty directory)"
	if len(lines) > 0 {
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
			"entries": len(lines),
		},
	}, nil
}

func readFileContent(link resource.Link, p string, info os.FileInfo) (resource.Result, error) {
	offset, hasOffset, err := parseNonNegInt(link.Query.Get("offset"))
	if err != nil {
		return resource.Result{}, fmt.Errorf("%w: offset: %v", resource.ErrInvalidLink, err)
	}
	limit, hasLimit, err := parseNonNegInt(link.Query.Get("limit"))
	if err != nil {
		return resource.Result{}, fmt.Errorf("%w: limit: %v", resource.ErrInvalidLink, err)
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return resource.Result{}, fmt.Errorf("file %s: %w", p, err)
	}
	probe := data
	if len(probe) > binaryProbe {
		probe = probe[:binaryProbe]
	}
	if bytes.IndexByte(probe, 0) >= 0 {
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
	if link.Query.Get("meta") == "true" {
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

func init() { resource.Register(fileResolver{}) }
