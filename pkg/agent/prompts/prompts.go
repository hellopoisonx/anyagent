package prompts

import (
	"context"
	"crypto/sha256"
	"embed"
	"fmt"
	"strings"
	"text/template"

	"anyagent/pkg/agent/skills"
	"anyagent/pkg/logs"

	otellog "go.opentelemetry.io/otel/log"
	"go.uber.org/zap"
)

//go:embed system/*.md
var systemFS embed.FS

//go:embed user/*.md
var userFS embed.FS

//go:embed dynamic/*.md
var dynamicFS embed.FS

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
	logs.Info("prompts: instructions", zap.Int("bytes", len(out)), zap.String("sha256", shortHash(out)),
		zap.Bool("user_level", role != "" || style != ""), zap.Bool("project_level", proj != ""),
		zap.Int("project_skills", skillCount))
	return out, nil
}

func System(name string) (string, error) { return render("system", name, nil) }

func Dynamic(name string, vars any) (string, error) { return render("dynamic", name, vars) }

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
	digest := shortHash(s)
	logs.Info("prompts: render",
		zap.String("kind", kind),
		zap.String("name", name),
		zap.Int("bytes", len(s)),
		zap.String("sha256", digest),
	)
	logs.Debug("prompts: render body",
		zap.String("kind", kind),
		zap.String("name", name),
		zap.Int("bytes", len(s)),
		zap.String("sha256", digest),
	)
	logs.EmitPayload(context.Background(), otellog.SeverityDebug, "anyagent.prompt.rendered", []byte(s),
		otellog.String("anyagent.log_kind", "raw_prompt_body"),
		otellog.String("prompt.kind", kind),
		otellog.String("prompt.name", name),
		otellog.String("prompt.sha256", digest),
	)
	return s, nil
}

func shortHash(s string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(s)))[:12]
}
