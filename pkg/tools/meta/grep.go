package meta

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"

	"anyagent/pkg/ai"
	"anyagent/pkg/tools"
)

const grepMaxFile = 16 << 10 << 10 // skip files above 16 MiB

type grepTool struct{}

type grepArgs struct {
	Pattern    string `json:"pattern"` // Go regexp
	Path       string `json:"path"`    // file or directory, default "."
	IgnoreCase bool   `json:"ignore_case"`
	Hidden     bool   `json:"hidden"`  // include dot-named entries under a directory
	Include    string `json:"include"` // directory reads: glob filter on base name, e.g. *.go
}

var grepDefinition = tools.Definition{
	Tool: ai.Tool{
		Name: "grep",
		Description: "Search file content with a Go regular expression, printing " +
			"path:line:text for each match. Path may be one file or a directory " +
			"tree; binary files and files above 16 MiB are skipped. Dot-named " +
			"entries are skipped unless hidden.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"pattern":     str("Go regular expression to match"),
				"path":        str("File or directory to search, defaults to the process cwd"),
				"ignore_case": boolean("Case-insensitive matching"),
				"hidden":      boolean("Include dot-named entries under a directory"),
				"include":     str("Directory reads: only search files whose base name matches this glob, e.g. *.go"),
			},
			"required":             []string{"pattern"},
			"additionalProperties": false,
		},
	},
	Visibility: tools.VisibilityPreinstalled,
	Enabled:    true,
}

func (grepTool) Definition() tools.Definition { return grepDefinition }
func (grepTool) Permission() tools.Permission { return tools.PermRead }

func (grepTool) Execute(ctx context.Context, args string) (string, error) {
	var a grepArgs
	if err := decode(args, &a); err != nil {
		return "", fmt.Errorf("grep: %w", err)
	}
	if a.Pattern == "" {
		return "", fmt.Errorf("grep: pattern must not be empty")
	}
	expr := a.Pattern
	if a.IgnoreCase {
		expr = "(?i)" + expr
	}
	re, err := regexp.Compile(expr)
	if err != nil {
		return "", fmt.Errorf("grep: %w", err)
	}
	if a.Path == "" {
		a.Path = "."
	}

	var matches []string
	capped := false
	search := func(display string, r *os.File) error {
		if len(matches) == maxGrepMatches {
			capped = true
			return fs.SkipAll
		}
		info, err := r.Stat()
		if err != nil || info.Size() > grepMaxFile {
			return nil
		}
		data, err := readAll(r, info.Size())
		if err != nil || looksBinary(data) {
			return err
		}
		sc := bufio.NewScanner(bytes.NewReader(data))
		sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		lineno := 0
		for sc.Scan() {
			lineno++
			if re.Match(sc.Bytes()) {
				matches = append(matches, fmt.Sprintf("%s:%d:%s", display, lineno, sc.Text()))
				if len(matches) == maxGrepMatches {
					capped = true
					return fs.SkipAll
				}
			}
		}
		return sc.Err()
	}

	info, err := os.Stat(a.Path)
	if err != nil {
		return "", fmt.Errorf("grep %s: %w", a.Path, err)
	}
	var walkErr error
	if !info.IsDir() {
		f, openErr := os.Open(a.Path)
		if openErr != nil {
			return "", fmt.Errorf("grep %s: %w", a.Path, openErr)
		}
		walkErr = search(a.Path, f)
		f.Close()
	} else {
		walkErr = walkTree(a.Path, a.Hidden, func(p string, rel []string, d fs.DirEntry) error {
			if d.IsDir() {
				return nil
			}
			if a.Include != "" {
				if ok, err := path.Match(a.Include, d.Name()); err != nil || !ok {
					return nil
				}
			}
			f, err := os.Open(p)
			if err != nil {
				return nil // unreadable file: skip
			}
			defer f.Close()
			return search(filepath.ToSlash(p), f)
		})
	}
	if walkErr != nil && !errors.Is(walkErr, fs.SkipAll) {
		return "", fmt.Errorf("grep %s: %w", a.Path, walkErr)
	}
	if len(matches) == 0 {
		return "(no matches)", nil
	}
	if capped {
		matches = append(matches, fmt.Sprintf("… results truncated at %d matches", maxGrepMatches))
	}
	return strings.Join(matches, "\n"), nil
}

// readAll reads r fully, pre-sizing the buffer from size.
func readAll(r *os.File, size int64) ([]byte, error) {
	buf := bytes.NewBuffer(make([]byte, 0, size+bytes.MinRead))
	_, err := buf.ReadFrom(r)
	return buf.Bytes(), err
}

func init() { tools.Register(grepTool{}) }
