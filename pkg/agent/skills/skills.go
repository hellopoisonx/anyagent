// Package skills scans the workspace once at startup: project guidance
// (project-root AGENTS.md and `.agents/AGENTS.md`) and skill metadata
// (`.agents/skills/<name>/SKILL.md` frontmatter). Only metadata is kept
// in memory — the full SKILL.md body stays on disk, where the model
// reads it on demand through the `read` tool — and the set is composed
// into the system prompt by prompts.Instructions.
//
// A missing `.agents/` directory is fine and yields an empty set, like a
// missing config.yaml. Skill-level content problems (missing
// frontmatter, missing description, malformed YAML) warn and skip that
// one skill instead of failing startup: the directory is workspace
// content the write tool can produce, so one bad file must not brick
// the agent. Unreadable directories are environmental and do fail.
package skills

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"anyagent/pkg/logs"

	"go.uber.org/zap"
	"go.yaml.in/yaml/v3"
)

// DefaultDir is the workspace directory scanned for project guidance and
// skills, relative to the workspace root.
const DefaultDir = ".agents"

// Metadata is one discovered skill: the prompt-level identity plus the
// SKILL.md path the model reads for the full body.
type Metadata struct {
	Name        string
	Description string
	Path        string
}

// Set is the startup scan result. The zero value means nothing was
// found; consumers treat it as "no project section".
type Set struct {
	Root         string
	RootAgentsMD string     // project-root AGENTS.md, "" when absent
	AgentsMD     string     // .agents/AGENTS.md, "" when absent
	Skills       []Metadata // sorted by Name
}

// Scan reads the project-root AGENTS.md plus root (the `.agents/`
// directory) and returns every guidance body plus each skill's
// metadata. Both AGENTS.md locations are scanned when present; when
// they carry the same content (a symlink or copy), only the root one is
// kept. See the package comment for the missing-vs-broken error policy.
func Scan(root string) (*Set, error) {
	set := &Set{Root: root}
	readMD := func(path string) (string, error) {
		body, err := os.ReadFile(path)
		switch {
		case err == nil:
			return strings.TrimSpace(string(body)), nil
		case errors.Is(err, fs.ErrNotExist):
			return "", nil
		default:
			return "", fmt.Errorf("skills: read %s: %w", path, err)
		}
	}
	cleanRoot := filepath.Clean(root)
	rootAgentsPath := filepath.Join(filepath.Dir(cleanRoot), "AGENTS.md")
	agentsPath := filepath.Join(cleanRoot, "AGENTS.md")
	var err error
	if set.RootAgentsMD, err = readMD(rootAgentsPath); err != nil {
		return nil, err
	}
	if agentsPath != rootAgentsPath {
		if set.AgentsMD, err = readMD(agentsPath); err != nil {
			return nil, err
		}
	}
	if set.RootAgentsMD != "" && set.RootAgentsMD == set.AgentsMD {
		set.AgentsMD = ""
	}

	entries, err := os.ReadDir(filepath.Join(root, "skills"))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("skills: read %s: %w", filepath.Join(root, "skills"), err)
	}
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		path := filepath.Join(root, "skills", e.Name(), "SKILL.md")
		body, err := os.ReadFile(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue // not a skill directory
		}
		if err != nil {
			return nil, fmt.Errorf("skills: read %s: %w", path, err)
		}
		m, err := metadata(e.Name(), path, string(body))
		if err != nil {
			logs.Warn("skills: scan skip", zap.String("dir", e.Name()), zap.String("reason", err.Error()))
			continue
		}
		set.Skills = append(set.Skills, *m)
	}
	sort.Slice(set.Skills, func(i, j int) bool { return set.Skills[i].Name < set.Skills[j].Name })

	logs.Info("skills: scan", zap.String("root", root),
		zap.Bool("root_agents_md", set.RootAgentsMD != ""), zap.Bool("agents_md", set.AgentsMD != ""),
		zap.Int("skills", len(set.Skills)))
	return set, nil
}

// metadata decodes one SKILL.md: `---`-delimited YAML frontmatter with a
// required description; name falls back to the skill directory name.
func metadata(dir, path, body string) (*Metadata, error) {
	raw, err := frontmatter(body)
	if err != nil {
		return nil, err
	}
	var fm struct {
		Name        string `yaml:"name"`
		Description string `yaml:"description"`
	}
	if err := yaml.Unmarshal([]byte(raw), &fm); err != nil {
		return nil, fmt.Errorf("frontmatter: %w", err)
	}
	name := strings.TrimSpace(fm.Name)
	if name == "" {
		name = dir
	}
	description := strings.TrimSpace(fm.Description)
	if description == "" {
		return nil, errors.New("frontmatter: empty description")
	}
	return &Metadata{Name: name, Description: description, Path: path}, nil
}

// frontmatter extracts the YAML block between the opening `---` line and
// the closing `---` line. Anything else is an error.
func frontmatter(body string) (string, error) {
	rest, ok := strings.CutPrefix(body, "---\n")
	if !ok {
		return "", errors.New("missing frontmatter")
	}
	var b strings.Builder
	for {
		line, after, ok := strings.Cut(rest, "\n")
		if !ok {
			return "", errors.New("unterminated frontmatter")
		}
		if line == "---" {
			return b.String(), nil
		}
		b.WriteString(line)
		b.WriteByte('\n')
		rest = after
	}
}
