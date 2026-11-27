package prompts

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"anyagent/pkg/agent/skills"
	"anyagent/pkg/logs"

	"go.uber.org/zap/zapcore"
)

func TestInstructions_NoUserSections(t *testing.T) {
	sys, err := System("system")
	if err != nil {
		t.Fatal(err)
	}
	got, err := Instructions("", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got != sys {
		t.Errorf("Instructions with empty env differs from System(\"system\"):\n got %q\nwant %q", got, sys)
	}
	if strings.Contains(got, "User-level instructions") {
		t.Errorf("empty env must not render the user-level section:\n%s", got)
	}
}

func TestInstructions_UserSections(t *testing.T) {
	got, err := Instructions("backend reviewer", "terse", nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"## User-level instructions",
		"- Role: backend reviewer",
		"- Style: terse",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	sys := strings.Index(got, "ReAct coding agent")
	if sys < 0 {
		t.Fatalf("system sentinel missing:\n%s", got)
	}
	for _, want := range []string{"## User-level instructions", "- Role: backend reviewer", "- Style: terse"} {
		if i := strings.Index(got, want); i < sys {
			t.Errorf("%q must come after the system section (i=%d, sys=%d)", want, i, sys)
		}
	}
}

func TestInstructions_OnlyStyle(t *testing.T) {
	got, err := Instructions("", "x", nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "- Style: x") {
		t.Errorf("missing style line in:\n%s", got)
	}
	if strings.Contains(got, "- Role:") {
		t.Errorf("empty role must not render a role line:\n%s", got)
	}
}

func TestInstructions_Project(t *testing.T) {
	set := &skills.Set{
		RootAgentsMD: "Be terse.",
		AgentsMD:     "Use the tools.",
		Skills: []skills.Metadata{{
			Name:        "deploy",
			Description: "How to ship a release",
			Path:        ".agents/skills/deploy/SKILL.md",
		}},
	}
	got, err := Instructions("", "", set)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"## Project context",
		"### Guidance (AGENTS.md)",
		"Be terse.",
		"### Guidance (.agents/AGENTS.md)",
		"Use the tools.",
		"### Skills",
		"- deploy: How to ship a release — SKILL.md at `.agents/skills/deploy/SKILL.md`",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in:\n%s", want, got)
		}
	}
	if strings.Contains(got, "User-level instructions") {
		t.Errorf("empty role/style must not render the user-level section:\n%s", got)
	}
}

func TestInstructions_EmptyProjectOmitted(t *testing.T) {
	sys, err := System("system")
	if err != nil {
		t.Fatal(err)
	}
	got, err := Instructions("", "", &skills.Set{})
	if err != nil {
		t.Fatal(err)
	}
	if got != sys {
		t.Errorf("empty scan result must not render the project section:\n got %q\nwant %q", got, sys)
	}
}

func TestDynamic_ReminderByteFormat(t *testing.T) {
	got, err := Dynamic("remain_tool_call_turn", map[string]int{"Remaining": 3})
	if err != nil {
		t.Fatal(err)
	}
	want := "<system_reminder>remain_tool_call_turn: 3</system_reminder>"
	if got != want {
		t.Errorf("byte format drifted:\n got %q\nwant %q", got, want)
	}
}

func TestDynamic_TruncateStub(t *testing.T) {
	got, err := Dynamic("truncate_stub", map[string]any{
		"Total":   9000,
		"Limit":   8192,
		"Preview": 400,
		"Head":    "head-bytes",
		"Tool":    "expand_tool_result",
		"CallID":  "call_42",
	})
	if err != nil {
		t.Fatal(err)
	}
	// Migrated verbatim from the former truncateStub Sprintf semantics.
	want := "[tool_result truncated: 9000 bytes exceed the 8192-byte view limit. First 400 bytes:\nhead-bytes\n… call expand_tool_result with call_id \"call_42\" to read the full output in pages.]"
	if got != want {
		t.Errorf("stub format drifted:\n got %q\nwant %q", got, want)
	}
}

func TestDynamic_StatusReminder(t *testing.T) {
	got, err := Dynamic("status_reminder", map[string]any{
		"CurrentStructuredTime":   "2026-10-12T10:00:00Z",
		"CurrentWorkingDirectory": "/home/hpxx/agent-demo",
		"CurrentProjectDirectory": "/home/hpxx/agent-demo",
		"Turn":                    3,
		"PendingAsyncToolCallIDs": []string{"inv_a1b2", "inv_c3d4"},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "<system_reminder>current_structured_time: 2026-10-12T10:00:00Z\n" +
		"current_working_directory: /home/hpxx/agent-demo\n" +
		"current_project_directory: /home/hpxx/agent-demo\n" +
		"current_turn: 3\n" +
		"pending_async_tool_calls: [inv_a1b2 inv_c3d4]</system_reminder>"
	if got != want {
		t.Errorf("status reminder format drifted:\n got %q\nwant %q", got, want)
	}
}

func TestRender_Errors(t *testing.T) {
	if _, err := Dynamic("no_such_prompt", nil); err == nil || !strings.Contains(err.Error(), `unknown dynamic prompt "no_such_prompt"`) {
		t.Errorf("unknown name: got err %v, want unknown-prompt error", err)
	}
	if _, err := Dynamic("remain_tool_call_turn", map[string]int{}); err == nil {
		t.Error("missing var must fail via missingkey=error, got nil error")
	}
}

func TestRender_AuditLog(t *testing.T) {
	var buf bytes.Buffer
	logs.Init(logs.WithOutput(&buf), logs.WithLevel(zapcore.DebugLevel))
	t.Cleanup(func() { logs.Init(logs.WithOutput(io.Discard)) })
	if _, err := Dynamic("remain_tool_call_turn", map[string]int{"Remaining": 1}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	for _, want := range []string{"prompts.render", `"sha256"`, "prompts.render.body"} {
		if !strings.Contains(out, want) {
			t.Errorf("audit log missing %q:\n%s", want, out)
		}
	}
}

// TestBaseAndProject: Instructions is exactly Base and Project composed; the
// split entry points feed the startup instructions/skills events separately.
func TestBaseAndProject(t *testing.T) {
	set := &skills.Set{
		RootAgentsMD: "Be terse.",
		Skills:       []skills.Metadata{{Name: "deploy", Description: "How to ship", Path: ".agents/skills/deploy/SKILL.md"}},
	}
	base, err := Base("", "")
	if err != nil {
		t.Fatal(err)
	}
	proj, err := Project(set)
	if err != nil {
		t.Fatal(err)
	}
	if proj == "" {
		t.Fatal("Project with a non-empty set rendered nothing")
	}
	full, err := Instructions("", "", set)
	if err != nil {
		t.Fatal(err)
	}
	if want := base + "\n\n" + proj; full != want {
		t.Errorf("Instructions != Base + Project:\n got %q\nwant %q", full, want)
	}

	// A nil or empty scan renders no project section.
	for name, empty := range map[string]*skills.Set{"nil": nil, "empty": {}} {
		got, err := Project(empty)
		if err != nil || got != "" {
			t.Errorf("Project(%s) = %q, %v; want empty", name, got, err)
		}
	}
}

func TestSystem_Resource(t *testing.T) {
	got, err := System("resource")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"file://", "manifest://", "agent://", "time://"} {
		if !strings.Contains(got, want) {
			t.Errorf("System(\"resource\") missing %q", want)
		}
	}
}
