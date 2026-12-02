// Package frontend embeds the htmx UI templates and static assets for pkg/web.
package frontend

import "embed"

// FS contains templates/* and static/* for serving the web UI without external build steps.
//
//go:embed templates/*.html static/*
var FS embed.FS
