package ctxmgr

import "anyagent/pkg/ai"

const OpSystem OpType = "system"

// SystemOp appends a system prompt checkpoint. It is idempotent at the tip:
// re-executing it while the tip already carries the identical prompt leaves
// the chain unchanged. An empty prompt is a programming error and panics.
func SystemOp(prompt string) Op {
	if prompt == "" {
		panic("ctxmgr: SystemOp: prompt must be non-empty")
	}
	payload := ai.Message{Role: ai.RoleSystem, Content: prompt}
	return func(prev *Checkpoint) *Checkpoint {
		if prev != nil && prev.OpType == OpSystem && prev.Payload == payload {
			return prev
		}
		return &Checkpoint{OpType: OpSystem, Payload: payload}
	}
}
