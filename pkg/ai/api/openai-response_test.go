package api

import (
	"testing"

	"github.com/openai/openai-go/v3/responses"

	"anyagent/pkg/ai"
)

// TestInputItemMapsNotificationRole: the agent-side notification role has
// no wire counterpart; it rides as a user message so providers never see
// a trailing tool_result without a following user turn.
func TestInputItemMapsNotificationRole(t *testing.T) {
	item := inputItem(ai.Message{Role: ai.RoleNotification, Content: "done"})
	if item.OfMessage == nil {
		t.Fatalf("notification mapped to %T, want a message item", item)
	}
	if got := item.OfMessage.Role; got != responses.EasyInputMessageRoleUser {
		t.Errorf("wire role = %q, want %q", got, responses.EasyInputMessageRoleUser)
	}
	if item.OfMessage.Content.OfString.Value != "done" {
		t.Errorf("content = %q, want %q", item.OfMessage.Content.OfString.Value, "done")
	}

	for _, role := range []ai.Role{ai.RoleSystem, ai.RoleDeveloper, ai.RoleUser, ai.RoleAssistant} {
		item := inputItem(ai.Message{Role: role, Content: "x"})
		if got := item.OfMessage.Role; got != responses.EasyInputMessageRole(role) {
			t.Errorf("role %q mapped to wire role %q, want identity", role, got)
		}
	}
}

// TestBuildParamsAcceptsNotificationRole: buildParams validates roles before
// inputItem maps them, so RoleNotification must pass validation here — not
// only in inputItem — or async tool notifications fail the whole request.
func TestBuildParamsAcceptsNotificationRole(t *testing.T) {
	c := New("key", "deepseek-flash")
	params, err := c.buildParams(
		ai.Message{Role: ai.RoleUser, Content: "hi"},
		ai.Message{Role: ai.RoleNotification, Content: "async tool done"},
	)
	if err != nil {
		t.Fatalf("buildParams: %v", err)
	}
	if len(params.Input.OfInputItemList) != 2 {
		t.Fatalf("items = %d, want 2", len(params.Input.OfInputItemList))
	}
	wire := params.Input.OfInputItemList[1]
	if wire.OfMessage == nil || wire.OfMessage.Role != responses.EasyInputMessageRoleUser {
		t.Errorf("notification item = %+v, want a user message item", wire)
	}
}
