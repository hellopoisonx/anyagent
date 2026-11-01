package ctxmgr

import "anyagent/pkg/tools"

const OpToolResult OpType = "tool_result"

// toolResultOp appends an asynchronous tool completion checkpoint: a
// notification message (role notification agent-side, user on the wire)
// carrying the invocation outcome, so the model sees the result and the
// agent side can tell it apart from genuine user input. The track only
// executes this op with a closed turn — mid-turn arrivals are buffered and
// flushed behind the closing assistant message (see Track.flushPending) —
// so the outcome always lands where the next assemble replays it.
func toolResultOp(c tools.Completed) Op {
	payload := c.Message()
	return func(*Checkpoint) *Checkpoint {
		return &Checkpoint{OpType: OpToolResult, Payload: payload}
	}
}
