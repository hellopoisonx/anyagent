package skills

import (
	"os"
	"path/filepath"
	"testing"
)

func TestScan_MissingEverything(t *testing.T) {
	t.Chdir(t.TempDir()) // no AGENTS.md here either
	set, err := Scan(".agents")
	if err != nil {
		t.Fatal(err)
	}
	if set.RootAgentsMD != "" || set.AgentsMD != "" || len(set.Skills) != 0 {
		t.Errorf("absent sources must yield an empty set, got %+v", set)
	}
}

func TestScan(t *testing.T) {
	t.Chdir(t.TempDir())
	write := func(rel, body string) {
		t.Helper()
		path := filepath.Join(rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("AGENTS.md", "# Root rules\n\nBe terse.\n")
	write(".agents/AGENTS.md", "# Agents rules\n\nUse the tools.\n")
	write(".agents/skills/deploy/SKILL.md", "---\nname: deploy\ndescription: How to ship a release\n---\n\nBody lives on disk.\n")
	write(".agents/skills/fallback/SKILL.md", "---\ndescription: Name comes from the directory\n---\nbody\n")
	write(".agents/skills/broken/SKILL.md", "no frontmatter here\n")
	write(".agents/skills/nodesc/SKILL.md", "---\nname: nodesc\n---\nbody\n")
	write(".agents/skills/.hidden/SKILL.md", "---\ndescription: hidden\n---\n")
	write(".agents/skills/assets/logo.txt", "not a skill")
	write(".agents/skills/orphan/readme.md", "no SKILL.md in here")

	set, err := Scan(".agents")
	if err != nil {
		t.Fatal(err)
	}
	if want := "# Root rules\n\nBe terse."; set.RootAgentsMD != want {
		t.Errorf("RootAgentsMD = %q, want %q", set.RootAgentsMD, want)
	}
	if want := "# Agents rules\n\nUse the tools."; set.AgentsMD != want {
		t.Errorf("AgentsMD = %q, want %q", set.AgentsMD, want)
	}
	if len(set.Skills) != 2 {
		t.Fatalf("Skills = %+v, want exactly deploy and fallback (broken/nodesc skipped, hidden/orphan/assets ignored)", set.Skills)
	}
	if set.Skills[0].Name != "deploy" || set.Skills[0].Description != "How to ship a release" || set.Skills[0].Path != filepath.Join(".agents", "skills", "deploy", "SKILL.md") {
		t.Errorf("deploy metadata = %+v", set.Skills[0])
	}
	if set.Skills[1].Name != "fallback" || set.Skills[1].Description != "Name comes from the directory" {
		t.Errorf("fallback metadata = %+v", set.Skills[1])
	}
}

func TestScan_RootOnlyGuidance(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := os.WriteFile("AGENTS.md", []byte("root only\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	set, err := Scan(".agents")
	if err != nil {
		t.Fatal(err)
	}
	if set.RootAgentsMD != "root only" || set.AgentsMD != "" {
		t.Errorf("got %+v", set)
	}
}

func TestScan_DuplicateGuidanceCollapsed(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, rel := range []string{"AGENTS.md", filepath.Join(".agents", "AGENTS.md")} {
		if err := os.MkdirAll(filepath.Dir(rel), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(rel, []byte("same guidance\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	set, err := Scan(".agents")
	if err != nil {
		t.Fatal(err)
	}
	if set.RootAgentsMD != "same guidance" || set.AgentsMD != "" {
		t.Errorf("identical guidance must be injected once, got %+v", set)
	}
}

func TestScan_UnreadableGuidance(t *testing.T) {
	t.Chdir(t.TempDir())
	// A directory where the guidance file must be: ReadFile fails with
	// EISDIR — environmental breakage, not skippable content.
	if err := os.MkdirAll(filepath.Join(".agents", "AGENTS.md"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := Scan(".agents"); err == nil {
		t.Fatal("Scan must fail when a guidance file is unreadable")
	}
}

func TestScan_UnreadableSkillsDir(t *testing.T) {
	t.Chdir(t.TempDir())
	// A file where the skills directory must be: ReadDir fails with
	// ENOTDIR — environmental breakage, not skippable content.
	if err := os.MkdirAll(".agents", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(".agents", "skills"), []byte("not a dir"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Scan(".agents"); err == nil {
		t.Fatal("Scan must fail when the skills path is unreadable")
	}
}

func TestScan_WorkspaceRootIgnoresCWD(t *testing.T) {
	cwdDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(cwdDir, "AGENTS.md"), []byte("cwd decoy\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Chdir(cwdDir)

	wsDir := t.TempDir()
	write := func(rel, body string) {
		t.Helper()
		path := filepath.Join(wsDir, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("AGENTS.md", "workspace root guidance\n")
	write(filepath.Join(DefaultDir, "AGENTS.md"), "workspace agents guidance\n")
	write(filepath.Join(DefaultDir, "skills", "demo", "SKILL.md"), "---\ndescription: Demo skill\n---\nbody\n")

	for _, root := range []string{
		filepath.Join(wsDir, DefaultDir),
		filepath.Join(wsDir, DefaultDir) + string(filepath.Separator),
	} {
		set, err := Scan(root)
		if err != nil {
			t.Fatalf("Scan(%q): %v", root, err)
		}
		if set.RootAgentsMD != "workspace root guidance" {
			t.Errorf("Scan(%q) RootAgentsMD = %q, want %q", root, set.RootAgentsMD, "workspace root guidance")
		}
		if set.AgentsMD != "workspace agents guidance" {
			t.Errorf("Scan(%q) AgentsMD = %q, want %q", root, set.AgentsMD, "workspace agents guidance")
		}
		if len(set.Skills) != 1 || set.Skills[0].Name != "demo" {
			t.Errorf("Scan(%q) Skills = %+v, want [demo]", root, set.Skills)
		}
	}

	emptyWS := t.TempDir()
	set, err := Scan(filepath.Join(emptyWS, DefaultDir))
	if err != nil {
		t.Fatalf("Scan(emptyWS): %v", err)
	}
	if set.RootAgentsMD != "" || set.AgentsMD != "" || len(set.Skills) != 0 {
		t.Errorf("empty workspace must not read CWD AGENTS.md, got %+v", set)
	}
}
