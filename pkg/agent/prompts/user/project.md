## Project context
{{- if .RootAgentsMD}}

### Guidance (AGENTS.md)

{{.RootAgentsMD}}
{{- end}}
{{- if .AgentsMD}}

### Guidance (.agents/AGENTS.md)

{{.AgentsMD}}
{{- end}}
{{- if .Skills}}

### Skills

Before applying a skill, read its SKILL.md first with the read tool.
{{range .Skills}}
- {{.Name}}: {{.Description}} — SKILL.md at `{{.Path}}`{{end}}
{{- end}}
