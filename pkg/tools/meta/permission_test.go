package meta

import (
	"testing"

	"anyagent/pkg/tools"
)

// TestToolPermissions pins each built-in tool's approval tier: the executor
// auto-approves by tier, so a misclassified tool would either bypass the
// prompt or stop the model for a read-only call.
func TestToolPermissions(t *testing.T) {
	want := map[string]tools.Permission{
		"read":               tools.PermRead,
		"glob":               tools.PermRead,
		"grep":               tools.PermRead,
		"expand_tool_result": tools.PermRead,
		"write":              tools.PermWrite,
		"edit":               tools.PermWrite,
		"bash":               tools.PermExec,
	}
	for name, perm := range want {
		got, ok := tools.PermissionForTenant("", name)
		if !ok {
			t.Errorf("tool %q is not registered", name)
			continue
		}
		if got != perm {
			t.Errorf("tool %q permission = %q, want %q", name, got, perm)
		}
		def, ok := tools.DefinitionForTenant("", name)
		if !ok {
			t.Errorf("tool %q definition missing", name)
			continue
		}
		if def.Visibility != tools.VisibilityPreinstalled || def.TenantID != "" || !def.Enabled {
			t.Errorf("tool %q def = (visibility=%q, tenantID=%q, enabled=%v), want (preinstalled, \"\", true)",
				name, def.Visibility, def.TenantID, def.Enabled)
		}
	}
}

func TestSchemaIntegerFields(t *testing.T) {
	cases := map[string][]string{
		"read":               {"offset", "limit", "depth"},
		"expand_tool_result": {"offset", "limit"},
	}
	for toolName, fields := range cases {
		def, ok := tools.DefinitionForTenant("", toolName)
		if !ok {
			t.Fatalf("tool %q not registered", toolName)
		}
		props, _ := def.Parameters["properties"].(map[string]any)
		for _, field := range fields {
			prop, _ := props[field].(map[string]any)
			if got := prop["type"]; got != "integer" {
				t.Errorf("%s.%s schema type = %v, want integer", toolName, field, got)
			}
		}
	}
}
