package ctxmgr

import (
	"anyagent/pkg/ai"
	"anyagent/pkg/tools"
)

const (
	OpToolResult   OpType = "tool_result"
	OpNotification OpType = "notification"
)

func toolResultOp(c tools.Completed) Op {
	payload := c.Message()
	return func(*Checkpoint) *Checkpoint {
		return &Checkpoint{OpType: OpToolResult, Payload: payload}
	}
}

func notificationOp(payload ai.Message) Op {
	return func(*Checkpoint) *Checkpoint {
		return &Checkpoint{OpType: OpNotification, Payload: payload}
	}
}
