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
		got, ok := tools.PermissionOf(name)
		if !ok {
			t.Errorf("tool %q is not registered", name)
			continue
		}
		if got != perm {
			t.Errorf("tool %q permission = %q, want %q", name, got, perm)
		}
	}
}
