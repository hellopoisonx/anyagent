package ctxmgr

import "anyagent/pkg/ai"

// OpModel marks checkpoints appended by the agent loop for one model turn:
// reasoning items, tool_call replays and the final assistant message.
const OpModel OpType = "model"

// ModelOp appends one model-output checkpoint. It is the in-process path
// the agent loop uses to fold a turn's non-text outputs (reasoning,
// tool_call) and the final assistant message back into the chain, so the
// next assemble replays them to the model. A nil payload is a programming
// error and panics.
func ModelOp(payload ai.Input) Op {
	if payload == nil {
		panic("ctxmgr: ModelOp: payload must be non-nil")
	}
	return func(*Checkpoint) *Checkpoint {
		return &Checkpoint{OpType: OpModel, Payload: payload}
	}
}

// ToolResultOp appends a synchronous tool result checkpoint: the outcome of
// a tool call executed inline by the loop, replayed as a function_call_output
// after the model's function_call. (Asynchronous outcomes arrive as
// tools.completed events and take the notification-message shape instead;
// see toolResultOp.) An empty CallID is a programming error and panics.
func ToolResultOp(result ai.ToolResult) Op {
	if result.CallID == "" {
		panic("ctxmgr: ToolResultOp: CallID must be non-empty")
	}
	return func(*Checkpoint) *Checkpoint {
		return &Checkpoint{OpType: OpToolResult, Payload: result}
	}
}
