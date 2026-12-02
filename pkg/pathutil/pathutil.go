package pathutil

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

var (
	// ErrInvalidPath indicates an empty or NUL-containing path.
	ErrInvalidPath = errors.New("pathutil: invalid path")
	// ErrOutsideRoot indicates a path escapes its allowed root directory.
	ErrOutsideRoot = errors.New("pathutil: path escapes root")
	// ErrDanglingSymlink indicates a symlink whose target does not exist.
	ErrDanglingSymlink = errors.New("pathutil: dangling symlink")
)

// IsWithin reports whether target is equal to or inside root using lexical
// relative-path semantics.
func IsWithin(root, target string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// Resolve resolves symlinks on the deepest existing ancestor of p and joins
// any non-existent trailing path segments. Dangling symlinks are rejected with
// ErrDanglingSymlink so callers cannot write through an escaping dangling link.
func Resolve(p string) (string, error) {
	if p == "" || strings.IndexByte(p, 0) >= 0 {
		return "", fmt.Errorf("%w: %q", ErrInvalidPath, p)
	}
	clean := filepath.Clean(p)
	var missing []string
	cur := clean
	for {
		fi, err := os.Lstat(cur)
		if err == nil {
			resolved, evalErr := filepath.EvalSymlinks(cur)
			if evalErr != nil {
				if fi.Mode()&os.ModeSymlink != 0 {
					return "", fmt.Errorf("%w: %q: %w", ErrDanglingSymlink, cur, evalErr)
				}
				return "", evalErr
			}
			for i := len(missing) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, missing[i])
			}
			return filepath.Clean(resolved), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return clean, nil
		}
		missing = append(missing, filepath.Base(cur))
		cur = parent
	}
}

// Contain resolves target relative to root (if relative) or directly (if
// absolute), verifies lexical and symlink-resolved containment inside root,
// and returns the resolved path within root.
func Contain(root, target string) (string, error) {
	if root == "" || strings.IndexByte(root, 0) >= 0 {
		return "", fmt.Errorf("%w: root %q", ErrInvalidPath, root)
	}
	if target == "" || strings.IndexByte(target, 0) >= 0 {
		return "", fmt.Errorf("%w: target %q", ErrInvalidPath, target)
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("pathutil: resolve root %q: %w", root, err)
	}
	resolvedRoot, err := Resolve(absRoot)
	if err != nil {
		return "", fmt.Errorf("pathutil: resolve root %q: %w", root, err)
	}

	var candidate string
	if filepath.IsAbs(target) {
		candidate = filepath.Clean(target)
	} else {
		candidate = filepath.Clean(filepath.Join(resolvedRoot, target))
	}
	if !IsWithin(absRoot, candidate) && !IsWithin(resolvedRoot, candidate) {
		return "", fmt.Errorf("%w: %q outside %q", ErrOutsideRoot, target, resolvedRoot)
	}

	resolvedTarget, err := Resolve(candidate)
	if err != nil {
		return "", err
	}
	if !IsWithin(resolvedRoot, resolvedTarget) {
		return "", fmt.Errorf("%w: %q escapes %q via symlink", ErrOutsideRoot, target, resolvedRoot)
	}
	return resolvedTarget, nil
}

// ContainAny validates that an absolute target path stays within at least one
// non-empty allowed root and contains no NUL bytes, ".." segments, or escaping
// or dangling symlinks.
func ContainAny(target string, roots ...string) (string, error) {
	if target == "" || strings.IndexByte(target, 0) >= 0 {
		return "", fmt.Errorf("%w: %q", ErrInvalidPath, target)
	}
	if !filepath.IsAbs(target) {
		return "", fmt.Errorf("%w: %q must be absolute", ErrInvalidPath, target)
	}
	for seg := range strings.SplitSeq(filepath.ToSlash(target), "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: %q contains traversal", ErrOutsideRoot, target)
		}
	}
	resolvedTarget, err := Resolve(target)
	if err != nil {
		return "", err
	}
	for _, root := range roots {
		if strings.TrimSpace(root) == "" {
			continue
		}
		absRoot, err := filepath.Abs(root)
		if err != nil {
			continue
		}
		resolvedRoot, err := Resolve(absRoot)
		if err != nil {
			continue
		}
		if IsWithin(resolvedRoot, resolvedTarget) {
			return resolvedTarget, nil
		}
	}
	return "", fmt.Errorf("%w: %q outside allowed roots", ErrOutsideRoot, target)
}
