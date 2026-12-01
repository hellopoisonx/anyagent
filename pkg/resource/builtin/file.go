package builtin

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"anyagent/pkg/resource"
)

const (
	TypeFile       = "file"
	binaryProbe    = 8 << 10
	maxListEntries = 5000
	maxGlobMatches = 5000
	maxGrepMatches = 500
	grepMaxFile    = 16 << 20 // skip files above 16 MiB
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

func (fileResolver) Edit(ctx context.Context, link resource.Link, req resource.EditRequest) (resource.Result, error) {
	if req.Old == "" {
		return resource.Result{}, fmt.Errorf("file: old must not be empty")
	}
	p, err := resolveFilePath(ctx, link.Path, true)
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

func (fileResolver) Glob(ctx context.Context, link resource.Link, req resource.GlobRequest) (resource.Result, error) {
	pattern := strings.TrimPrefix(req.Pattern, "/")
	if pattern == "" {
		return resource.Result{}, fmt.Errorf("file: pattern must not be empty")
	}
	base, err := resolveFilePath(ctx, link.Path, false)
	if err != nil {
		return resource.Result{}, err
	}
	if _, err := os.Stat(base); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return resource.Result{}, fmt.Errorf("%w: %s", resource.ErrNotFound, base)
		}
		return resource.Result{}, fmt.Errorf("file %s: %w", base, err)
	}

	hidden := req.Hidden || link.Query.Get("hidden") == "true"
	pats := strings.Split(pattern, "/")
	var matches []string
	capped := false
	err = filepath.WalkDir(base, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if p != base && d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return walkErr
		}
		if p == base {
			return nil
		}
		rel, relErr := filepath.Rel(base, p)
		if relErr != nil {
			return relErr
		}
		parts := strings.Split(rel, string(filepath.Separator))
		// Prune dot-named entries the pattern only reaches via wildcards;
		// a literal dot segment in the pattern still matches explicitly.
		if !hidden && strings.HasPrefix(d.Name(), ".") && wildcardAt(pats, len(parts)-1) {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		if matchSegments(pats, parts) {
			if len(matches) == maxGlobMatches {
				capped = true
				return fs.SkipAll
			}
			matches = append(matches, filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil && !errors.Is(err, fs.SkipAll) {
		return resource.Result{}, fmt.Errorf("file %s: %w", base, err)
	}
	count := len(matches)
	content := "(no matches)"
	if count > 0 {
		if capped {
			matches = append(matches, fmt.Sprintf("… results truncated at %d entries", maxGlobMatches))
		}
		content = strings.Join(matches, "\n")
	}
	return resource.Result{
		Link:    link,
		Content: content,
		Meta: map[string]any{
			"path":    base,
			"matches": count,
		},
	}, nil
}

func (fileResolver) Grep(ctx context.Context, link resource.Link, req resource.GrepRequest) (resource.Result, error) {
	re, err := compileGrepRegexp(req)
	if err != nil {
		return resource.Result{}, err
	}
	base, err := resolveFilePath(ctx, link.Path, false)
	if err != nil {
		return resource.Result{}, err
	}
	info, err := os.Stat(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return resource.Result{}, fmt.Errorf("%w: %s", resource.ErrNotFound, base)
		}
		return resource.Result{}, fmt.Errorf("file %s: %w", base, err)
	}

	hidden := req.Hidden || link.Query.Get("hidden") == "true"
	include := req.Include
	if include == "" {
		include = link.Query.Get("include")
	}

	var matches []string
	capped := false
	searchFile := func(display string, f *os.File) error {
		if len(matches) == maxGrepMatches {
			capped = true
			return fs.SkipAll
		}
		fi, statErr := f.Stat()
		if statErr != nil || fi.Size() > grepMaxFile {
			return nil
		}
		data, readErr := readFileSized(f, fi.Size())
		if readErr != nil || looksBinary(data) {
			return readErr
		}
		return scanGrepLines(display, data, re, &matches, &capped)
	}

	var walkErr error
	if !info.IsDir() {
		f, openErr := os.Open(base)
		if openErr != nil {
			return resource.Result{}, fmt.Errorf("file %s: %w", base, openErr)
		}
		walkErr = searchFile(filepath.ToSlash(base), f)
		f.Close()
	} else {
		walkErr = filepath.WalkDir(base, func(cur string, d fs.DirEntry, err error) error {
			if err != nil {
				if cur != base && d != nil && d.IsDir() {
					return fs.SkipDir
				}
				return err
			}
			if cur == base {
				return nil
			}
			if !hidden && strings.HasPrefix(d.Name(), ".") {
				if d.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			if d.IsDir() {
				return nil
			}
			if include != "" {
				if ok, matchErr := path.Match(include, d.Name()); matchErr != nil || !ok {
					return nil
				}
			}
			f, openErr := os.Open(cur)
			if openErr != nil {
				return nil // unreadable file: skip
			}
			defer f.Close()
			return searchFile(filepath.ToSlash(cur), f)
		})
	}
	if walkErr != nil && !errors.Is(walkErr, fs.SkipAll) {
		return resource.Result{}, fmt.Errorf("file %s: %w", base, walkErr)
	}
	return formatGrepResult(link, matches, capped, map[string]any{"path": base}), nil
}

func (fileResolver) Exec(ctx context.Context, link resource.Link, req resource.ExecRequest) (resource.Result, error) {
	if req.Command == "" {
		return resource.Result{}, fmt.Errorf("file: command must not be empty")
	}
	dir, err := resolveFilePath(ctx, link.Path, false)
	if err != nil {
		return resource.Result{}, err
	}
	info, err := os.Stat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return resource.Result{}, fmt.Errorf("%w: %s", resource.ErrNotFound, dir)
		}
		return resource.Result{}, fmt.Errorf("file %s: %w", dir, err)
	}
	if !info.IsDir() {
		return resource.Result{}, fmt.Errorf("file %s: not a directory", dir)
	}

	runCtx := ctx
	var cancel context.CancelFunc
	if req.Timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}

	cmd := exec.CommandContext(runCtx, "bash", "-c", req.Command)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if req.Timeout > 0 && runCtx.Err() == context.DeadlineExceeded {
		return resource.Result{}, fmt.Errorf("file %s: timed out after %s", dir, req.Timeout)
	}
	output := string(out)
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
			output += fmt.Sprintf("\n(exit status %d)", exitCode)
		} else {
			return resource.Result{}, fmt.Errorf("file %s: %w", dir, err)
		}
	}
	return resource.Result{
		Link:    link,
		Content: output,
		Meta: map[string]any{
			"dir":      dir,
			"exitCode": exitCode,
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

func looksBinary(b []byte) bool {
	if len(b) > binaryProbe {
		b = b[:binaryProbe]
	}
	return bytes.IndexByte(b, 0) >= 0
}

func readFileSized(r *os.File, size int64) ([]byte, error) {
	buf := bytes.NewBuffer(make([]byte, 0, size+bytes.MinRead))
	_, err := buf.ReadFrom(r)
	return buf.Bytes(), err
}

func wildcardAt(pats []string, i int) bool {
	if i >= len(pats) || pats[i] == "**" {
		return true
	}
	return strings.ContainsAny(pats[i], "*?[")
}

func matchSegments(pats, parts []string) bool {
	switch {
	case len(pats) == 0:
		return len(parts) == 0
	case pats[0] == "**":
		for skip := 0; skip <= len(parts); skip++ {
			if matchSegments(pats[1:], parts[skip:]) {
				return true
			}
		}
		return false
	case len(parts) == 0:
		return false
	}
	ok, err := path.Match(pats[0], parts[0])
	return ok && err == nil && matchSegments(pats[1:], parts[1:])
}

func compileGrepRegexp(req resource.GrepRequest) (*regexp.Regexp, error) {
	if req.Pattern == "" {
		return nil, fmt.Errorf("grep: pattern must not be empty")
	}
	expr := req.Pattern
	if req.IgnoreCase {
		expr = "(?i)" + expr
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		return nil, fmt.Errorf("grep: %w", err)
	}
	return re, nil
}

func scanGrepLines(display string, data []byte, re *regexp.Regexp, matches *[]string, capped *bool) error {
	sc := bufio.NewScanner(bytes.NewReader(data))
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	lineno := 0
	for sc.Scan() {
		lineno++
		if re.Match(sc.Bytes()) {
			*matches = append(*matches, fmt.Sprintf("%s:%d:%s", display, lineno, sc.Text()))
			if len(*matches) == maxGrepMatches {
				*capped = true
				return fs.SkipAll
			}
		}
	}
	return sc.Err()
}

func formatGrepResult(link resource.Link, matches []string, capped bool, meta map[string]any) resource.Result {
	count := len(matches)
	if meta == nil {
		meta = map[string]any{}
	}
	meta["matches"] = count
	if count == 0 {
		return resource.Result{Link: link, Content: "(no matches)", Meta: meta}
	}
	if capped {
		matches = append(matches, fmt.Sprintf("… results truncated at %d matches", maxGrepMatches))
	}
	return resource.Result{Link: link, Content: strings.Join(matches, "\n"), Meta: meta}
}

func init() { resource.Register(fileResolver{}) }
