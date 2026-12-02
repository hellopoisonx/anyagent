package resource

import (
	"context"

	"anyagent/pkg/bus"
)

// Scope bundles the ambient execution context (tenant, agent, workspace, and
// event bus) attached once at the tool execution seam.
type Scope struct {
	TenantID  string
	AgentID   string
	Workspace string
	Bus       *bus.Bus
}

type scopeKey struct{}

// WithScope attaches s to ctx.
func WithScope(ctx context.Context, s Scope) context.Context {
	return context.WithValue(ctx, scopeKey{}, s)
}

// ScopeFrom returns the Scope attached to ctx.
func ScopeFrom(ctx context.Context) Scope {
	if ctx == nil {
		return Scope{}
	}
	s, _ := ctx.Value(scopeKey{}).(Scope)
	return s
}

func WithWorkspace(ctx context.Context, dir string) context.Context {
	s := ScopeFrom(ctx)
	s.Workspace = dir
	return WithScope(ctx, s)
}

func WorkspaceFrom(ctx context.Context) string {
	return ScopeFrom(ctx).Workspace
}

func WithTenantID(ctx context.Context, id string) context.Context {
	s := ScopeFrom(ctx)
	s.TenantID = id
	return WithScope(ctx, s)
}

func TenantIDFrom(ctx context.Context) string {
	return ScopeFrom(ctx).TenantID
}

func WithAgentID(ctx context.Context, id string) context.Context {
	s := ScopeFrom(ctx)
	s.AgentID = id
	return WithScope(ctx, s)
}

func AgentIDFrom(ctx context.Context) string {
	return ScopeFrom(ctx).AgentID
}

func WithBus(ctx context.Context, b *bus.Bus) context.Context {
	s := ScopeFrom(ctx)
	s.Bus = b
	return WithScope(ctx, s)
}

// BusFrom returns the event bus from ctx's Scope.
func BusFrom(ctx context.Context) (*bus.Bus, bool) {
	b := ScopeFrom(ctx).Bus
	return b, b != nil
}
