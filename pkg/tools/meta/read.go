package meta

import (
	"context"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/resource"
	"anyagent/pkg/tools"
)

type readTool struct{}

type readArgs struct {
	Path      string `json:"path"`
	Offset    int    `json:"offset"`    // files: 1-based first line to return
	Limit     int    `json:"limit"`     // files: max lines to return
	Meta      bool   `json:"meta"`      // include size/mode/mtime
	Hidden    bool   `json:"hidden"`    // directories: include dot-named entries
	Recursive bool   `json:"recursive"` // directories: walk subdirectories
	Depth     int    `json:"depth"`     // recursive only: max levels below path, 0 = unlimited
}

var readDefinition = tools.Definition{
	Tool: ai.Tool{
		Name: "read",
		Description: "Read a file's text content, list a directory's entries, or resolve a <type>://<path> resource link " +
			"(e.g. manifest://, file://, agent://, time://). " +
			"Files support line ranges via offset/limit. Directories list direct " +
			"children, or the whole subtree with recursive (depth caps levels " +
			"below path, 0 = unlimited). meta includes size/mode/mtime; hidden " +
			"includes dot-named entries in listings.",
		Parameters: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"path":      str("File/directory path or <type>://<path> resource link"),
				"offset":    num("File reads: 1-based first line to return"),
				"limit":     num("File reads: maximum number of lines to return"),
				"meta":      boolean("Include size, mode, and modification time"),
				"hidden":    boolean("Directory reads: include dot-named entries"),
				"recursive": boolean("Directory reads: walk subdirectories"),
				"depth":     num("Directory reads with recursive: maximum depth below path, 0 = unlimited"),
			},
			"required":             []string{"path"},
			"additionalProperties": false,
		},
	},
	Visibility: tools.VisibilityPreinstalled,
	Enabled:    true,
}

func (readTool) Definition() tools.Definition { return readDefinition }
func (readTool) Permission() tools.Permission { return tools.PermRead }

func (readTool) Execute(ctx context.Context, args string) (string, error) {
	var a readArgs
	if err := decode(args, &a); err != nil {
		return "", fmt.Errorf("read: %w", err)
	}
	if a.Path == "" {
		return "", fmt.Errorf("read: path must not be empty")
	}
	if resource.IsLink(a.Path) {
		return readResource(ctx, a)
	}
	info, err := os.Stat(a.Path)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", a.Path, err)
	}
	if info.IsDir() {
		return readDir(a)
	}
	return readFile(a, info)
}

func readResource(ctx context.Context, a readArgs) (string, error) {
	link, err := resource.Parse(a.Path)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", a.Path, err)
	}
	if a.Offset > 0 || a.Limit > 0 || a.Hidden || a.Meta || a.Recursive || a.Depth > 0 {
		if link.Query == nil {
			link.Query = url.Values{}
		}
		if a.Offset > 0 && link.Query.Get("offset") == "" {
			link.Query.Set("offset", strconv.Itoa(a.Offset))
		}
		if a.Limit > 0 && link.Query.Get("limit") == "" {
			link.Query.Set("limit", strconv.Itoa(a.Limit))
		}
		if a.Hidden && link.Query.Get("hidden") == "" {
			link.Query.Set("hidden", "true")
		}
		if a.Meta && link.Query.Get("meta") == "" {
			link.Query.Set("meta", "true")
		}
		if a.Recursive && link.Query.Get("recursive") == "" {
			link.Query.Set("recursive", "true")
		}
		if a.Depth > 0 && link.Query.Get("depth") == "" {
			link.Query.Set("depth", strconv.Itoa(a.Depth))
		}
	}
	res, err := resource.ResolveLink(ctx, link)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", a.Path, err)
	}
	return truncate(res.Content, maxReadOutput), nil
}

// readFile returns the file's content with a 1-based line range applied
// and, when meta is set, a header describing the file.
func readFile(a readArgs, info os.FileInfo) (string, error) {
	data, err := os.ReadFile(a.Path)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", a.Path, err)
	}
	if looksBinary(data) {
		return "", fmt.Errorf("read %s: binary file, content not displayed", a.Path)
	}
	lines := strings.Split(string(data), "\n")
	start := a.Offset
	if start < 1 {
		start = 1
	}
	if start > len(lines) {
		return fmt.Sprintf("(offset %d is beyond the last line %d)", a.Offset, len(lines)), nil
	}
	end := len(lines)
	if a.Limit > 0 && start-1+a.Limit < end {
		end = start - 1 + a.Limit
	}

	var b strings.Builder
	if a.Meta {
		fmt.Fprintf(&b, "# %s size=%d mode=%s modified=%s\n",
			a.Path, info.Size(), info.Mode(), info.ModTime().UTC().Format(time.RFC3339))
	}
	b.WriteString(strings.Join(lines[start-1:end], "\n"))
	return truncate(b.String(), maxReadOutput), nil
}

// readDir lists entries, walking the subtree when recursive is set. The
// listing is capped at maxListEntries entries.
func readDir(a readArgs) (string, error) {
	var lines []string
	capped := false
	collect := func(path string, rel []string, d fs.DirEntry) error {
		if len(lines) == maxListEntries {
			capped = true
			return fs.SkipAll
		}
		name := filepath.Join(rel...)
		if d.IsDir() {
			name += "/"
		}
		line := name
		if a.Meta {
			if info, err := d.Info(); err == nil {
				line = fmt.Sprintf("%-11s %10d %s %s",
					info.Mode(), info.Size(), info.ModTime().UTC().Format(time.RFC3339), name)
			}
		}
		lines = append(lines, line)
		return nil
	}

	var err error
	if a.Recursive {
		depth := 0 // 0 = unlimited
		if a.Depth > 0 {
			depth = a.Depth
		}
		err = walkTree(a.Path, a.Hidden, func(path string, rel []string, d fs.DirEntry) error {
			if depth > 0 && len(rel) > depth {
				if d.IsDir() {
					return fs.SkipDir
				}
				return nil
			}
			return collect(path, rel, d)
		})
	} else {
		dirEntries, readErr := os.ReadDir(a.Path)
		if readErr != nil {
			return "", fmt.Errorf("read %s: %w", a.Path, readErr)
		}
		sort.Slice(dirEntries, func(i, j int) bool { return dirEntries[i].Name() < dirEntries[j].Name() })
		for _, d := range dirEntries {
			if !a.Hidden && strings.HasPrefix(d.Name(), ".") {
				continue
			}
			if collect(filepath.Join(a.Path, d.Name()), []string{d.Name()}, d) != nil {
				break
			}
		}
	}
	if err != nil {
		return "", fmt.Errorf("read %s: %w", a.Path, err)
	}
	if len(lines) == 0 {
		return "(empty directory)", nil
	}
	if capped {
		lines = append(lines, fmt.Sprintf("… listing truncated at %d entries", maxListEntries))
	}
	return strings.Join(lines, "\n"), nil
}

func init() { tools.Register(readTool{}) }
