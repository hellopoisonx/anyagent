package builtin

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"strings"

	"anyagent/pkg/resource"
)

const maxGrepMatches = 500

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

func grepContent(link resource.Link, content string, re *regexp.Regexp, meta map[string]any) (resource.Result, error) {
	var matches []string
	capped := false
	if err := scanGrepLines(link.String(), []byte(content), re, &matches, &capped); err != nil && !errors.Is(err, fs.SkipAll) {
		return resource.Result{}, fmt.Errorf("%s %s: %w", link.Type, link.Path, err)
	}
	return formatGrepResult(link, matches, capped, meta), nil
}
