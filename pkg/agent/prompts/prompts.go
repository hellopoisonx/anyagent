// Package prompts renders every model-facing instruction text from
// editable markdown embedded at build time. System-level prompts are
// static (system/), user-level sections are passed in by the caller —
// the role and style resolved from config (user/), and per-request
// dynamic injections — truncation stubs and <system_reminder> fragments
// — live in dynamic/. Every render is audited through logs: kind, name,
// vars, byte count, and a content hash, with the full body at debug
// level.
//
// Templates are parsed once in init; runtime lookups hit a plain map, so
// a prompt name never reaches the filesystem. A parse failure panics —
// broken template syntax is a programmer error, fatal at init like
// tools.MustRegister — while render-time failures (unknown name, missing
// var) return errors for the caller to turn into an observation.
package prompts

import (
	"crypto/sha256"
	"embed"
	"fmt"
	"strings"
	"text/template"

	"anyagent/pkg/agent/skills"
	"anyagent/pkg/logs"

	"go.uber.org/zap"
)

//go:embed system/*.md
var systemFS embed.FS

//go:embed user/*.md
var userFS embed.FS

//go:embed dynamic/*.md
var dynamicFS embed.FS

// templates holds every parsed prompt: outer key is the kind directory
// (system/user/dynamic), inner key the file stem.
var templates map[string]map[string]*template.Template

func init() {
	templates = make(map[string]map[string]*template.Template, 3)
	for kind, fsys := range map[string]embed.FS{"system": systemFS, "user": userFS, "dynamic": dynamicFS} {
		entries, err := fsys.ReadDir(kind)
		if err != nil {
			panic(fmt.Sprintf("prompts: read %s: %v", kind, err))
		}
		tt := make(map[string]*template.Template, len(entries))
		for _, e := range entries {
			if e.IsDir() || !strings.HasSuffix(e.Name(), ".md") {
				continue
			}
			body, err := fsys.ReadFile(kind + "/" + e.Name())
			if err != nil {
				panic(fmt.Sprintf("prompts: read %s/%s: %v", kind, e.Name(), err))
			}
			t, err := template.New(e.Name()).Option("missingkey=error").Parse(string(body))
			if err != nil {
				panic(fmt.Sprintf("prompts: parse %s/%s: %v", kind, e.Name(), err))
			}
			tt[strings.TrimSuffix(e.Name(), ".md")] = t
		}
		templates[kind] = tt
	}
}

// Base composes the process-wide instructions: the embedded system-level
// markdown, then the user-level section when role or style is non-empty
// (both resolved from config by the caller). Audited.
func Base(role, style string) (string, error) {
	sys, err := System("system")
	if err != nil {
		return "", err
	}
	if role == "" && style == "" {
		return sys, nil
	}
	user, err := render("user", "user", map[string]string{"Role": role, "Style": style})
	if err != nil {
		return "", err
	}
	return sys + "\n\n" + user, nil
}

// Project renders the project section of a .agents scan result: AGENTS.md
// guidance (project root and `.agents/`) plus the skill metadata index (the
// bodies stay on disk for the read tool). A nil or empty set renders to ""
// so the caller can skip emitting a skills event. Audited when non-empty.
func Project(project *skills.Set) (string, error) {
	if project == nil || (project.RootAgentsMD == "" && project.AgentsMD == "" && len(project.Skills) == 0) {
		return "", nil
	}
	return render("user", "project", project)
}

// Instructions composes the full system prompt in one blob: Base, then the
// Project section when the scan found anything. Startup that feeds ctxmgr
// per-section events calls Base and Project separately instead. Audited.
func Instructions(role, style string, project *skills.Set) (string, error) {
	out, err := Base(role, style)
	if err != nil {
		return "", err
	}
	proj, err := Project(project)
	if err != nil {
		return "", err
	}
	if proj != "" {
		out += "\n\n" + proj
	}
	skillCount := 0
	if project != nil {
		skillCount = len(project.Skills)
	}
	logs.Info("prompts.instructions", zap.Int("bytes", len(out)), zap.String("sha256", shortHash(out)),
		zap.Bool("user_level", role != "" || style != ""), zap.Bool("project_level", proj != ""),
		zap.Int("project_skills", skillCount))
	return out, nil
}

// System renders an embedded system-level markdown by name (file stem),
// e.g. System("compact"). Audited.
func System(name string) (string, error) { return render("system", name, nil) }

// Dynamic renders a dynamic injection fragment (truncation stubs,
// system reminders) by name with vars. Audited.
func Dynamic(name string, vars any) (string, error) { return render("dynamic", name, vars) }

// render is the only rendering path: map lookup, execute with
// missingkey=error, trim the trailing newline the source file carries,
// and audit the result. Leading separators (e.g. the newline before a
// system_reminder) are the caller's business.
func render(kind, name string, vars any) (string, error) {
	t, ok := templates[kind][name]
	if !ok {
		return "", fmt.Errorf("prompts: unknown %s prompt %q", kind, name)
	}
	var b strings.Builder
	if err := t.Execute(&b, vars); err != nil {
		return "", fmt.Errorf("prompts: render %s/%s: %w", kind, name, err)
	}
	s := strings.TrimRight(b.String(), "\n")
	args := []zap.Field{zap.String("kind", kind), zap.String("name", name),
		zap.Int("bytes", len(s)), zap.String("sha256", shortHash(s))}
	if vars != nil {
		args = append(args, zap.Any("vars", vars))
	}
	logs.Info("prompts.render", args...)
	logs.Debug("prompts.render.body", zap.String("kind", kind), zap.String("name", name), zap.String("body", s))
	return s, nil
}

// shortHash is the audited content fingerprint: 12 hex chars of sha256.
func shortHash(s string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(s)))[:12]
}
