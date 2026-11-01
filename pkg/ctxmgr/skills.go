package ctxmgr

import "anyagent/pkg/ai"

const OpSkills OpType = "skills"

// skillsOp appends a project-section checkpoint (AGENTS.md guidance plus the
// skill metadata index) as a system message. It is idempotent at the tip:
// re-executing it while the tip already carries the identical section leaves
// the chain unchanged. An empty section — a .agents scan that found nothing —
// is valid and appends nothing.
func skillsOp(section string) Op {
	payload := ai.Message{Role: ai.RoleSystem, Content: section}
	return func(prev *Checkpoint) *Checkpoint {
		if section == "" {
			return prev
		}
		if prev != nil && prev.OpType == OpSkills && prev.Payload == payload {
			return prev
		}
		return &Checkpoint{OpType: OpSkills, Payload: payload}
	}
}
