package ctxmgr

import "anyagent/pkg/ai"

const OpUser OpType = "user"

// userOp appends a user message checkpoint.
func userOp(msg ai.Message) Op {
	return func(*Checkpoint) *Checkpoint {
		return &Checkpoint{OpType: OpUser, Payload: msg}
	}
}
