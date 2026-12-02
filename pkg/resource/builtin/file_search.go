package builtin

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"

	"anyagent/pkg/pathutil"
	"anyagent/pkg/resource"
)

const (
	maxGlobMatches = 5000
	grepMaxFile    = 16 << 20 // skip files above 16 MiB
)

func walkSubtree(base string, skipHidden bool, fn func(cur, rel string, d fs.DirEntry) error) error {
	return filepath.WalkDir(base, func(cur string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if cur != base && d != nil && d.IsDir() {
				return fs.SkipDir
			}
			return walkErr
		}
		if cur == base {
			return nil
		}
		if skipHidden && strings.HasPrefix(d.Name(), ".") {
			if d.IsDir() {
				return fs.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(base, cur)
		if err != nil {
			return err
		}
		return fn(cur, rel, d)
	})
}

func (fileResolver) Glob(ctx context.Context, link resource.Link, req resource.GlobRequest) (resource.Result, error) {
	pattern := strings.TrimPrefix(req.Pattern, "/")
	if pattern == "" {
		return resource.Result{}, fmt.Errorf("file: pattern must not be empty")
	}
	base, _, err := statFilePath(ctx, link.Path)
	if err != nil {
		return resource.Result{}, err
	}

	ws := resource.WorkspaceFrom(ctx)
	hidden := req.Hidden || link.QueryBool("hidden")
	pats := strings.Split(pattern, "/")
	var matches []string
	capped := false
	err = walkSubtree(base, false, func(cur string, rel string, d fs.DirEntry) error {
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
			if ws != "" {
				if _, containErr := pathutil.Contain(ws, cur); containErr != nil {
					return nil
				}
			}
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
	base, info, err := statFilePath(ctx, link.Path)
	if err != nil {
		return resource.Result{}, err
	}

	ws := resource.WorkspaceFrom(ctx)
	hidden := req.Hidden || link.QueryBool("hidden")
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
		if statErr != nil || fi.IsDir() || fi.Size() > grepMaxFile {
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
		walkErr = walkSubtree(base, !hidden, func(cur, _ string, d fs.DirEntry) error {
			if d.IsDir() {
				return nil
			}
			if include != "" {
				if ok, matchErr := path.Match(include, d.Name()); matchErr != nil || !ok {
					return nil
				}
			}
			target := cur
			if ws != "" {
				resolved, containErr := pathutil.Contain(ws, cur)
				if containErr != nil {
					return nil // skip escaping or dangling symlink
				}
				target = resolved
			}
			f, openErr := os.Open(target)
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
	dir, info, err := statFilePath(ctx, link.Path)
	if err != nil {
		return resource.Result{}, err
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
