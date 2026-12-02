package ctxmgr

import (
	"strings"

	"anyagent/pkg/ai"
	"anyagent/pkg/tools"
)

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

// SkillsOp appends a project-section checkpoint (AGENTS.md guidance plus the
// skill metadata index) as a system message. It is idempotent at the tip:
// re-executing it while the tip already carries the identical section leaves
// the chain unchanged. An empty section — a .agents scan that found nothing —
// is valid and appends nothing.
func SkillsOp(section string) Op {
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

// UserOp appends a user message checkpoint.
func UserOp(content string) Op {
	payload := ai.Message{Role: ai.RoleUser, Content: content}
	return func(*Checkpoint) *Checkpoint {
		return &Checkpoint{OpType: OpUser, Payload: payload}
	}
}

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

// ToolResultOp appends a tool result checkpoint replayed as a
// function_call_output after the model's function_call. For asynchronous tool
// calls, pass the executor's invocationID so the track records it as open until
// tools.EventCompleted arrives; pass "" for synchronous calls. An empty CallID
// is a programming error and panics.
func ToolResultOp(result ai.ToolResult, invocationID string) Op {
	if result.CallID == "" {
		panic("ctxmgr: ToolResultOp: CallID must be non-empty")
	}
	return func(*Checkpoint) *Checkpoint {
		return &Checkpoint{
			OpType:            OpToolResult,
			Payload:           result,
			asyncInvocationID: invocationID,
		}
	}
}

// InjectOp appends a dynamically injected checkpoint: produce runs when the
// track executes the op — under the write lock, with the current tip — so the
// payload reflects state at injection time, not at op construction. A produce
// returning nil injects nothing. A nil produce is a programming error and
// panics.
func InjectOp(produce func(prev *Checkpoint) ai.Input) Op {
	if produce == nil {
		panic("ctxmgr: InjectOp: produce must be non-nil")
	}
	return func(prev *Checkpoint) *Checkpoint {
		payload := produce(prev)
		if payload == nil {
			return prev
		}
		return &Checkpoint{OpType: OpInject, Payload: payload}
	}
}

// asyncToolResultOp appends an asynchronous tool completion as a notification
// message checkpoint.
func asyncToolResultOp(c tools.Completed) Op {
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

// compressOp condenses the LLM-visible window (from prev back to its nearest
// Head) into a single Head checkpoint, forking the chain: the compressed
// history stays reachable through Prev but drops out of the visible window.
func compressOp() Op {
	return func(prev *Checkpoint) *Checkpoint {
		inputs := foldChain(prev, false)
		if len(inputs) == 0 {
			return prev
		}
		return &Checkpoint{OpType: OpCompress, Payload: compress(inputs), Head: true}
	}
}

// compress is the built-in compression strategy: it joins the window's
// message contents into a single system message. Inject a different strategy
// (e.g. an LLM-generated summary) by executing a custom op via Track.ExecContext.
func compress(inputs []ai.Input) ai.Input {
	var sb strings.Builder
	for _, in := range inputs {
		m, ok := in.(ai.Message)
		if !ok {
			continue
		}
		if sb.Len() > 0 {
			sb.WriteByte('\n')
		}
		sb.WriteString(m.Content)
	}
	return ai.Message{Role: ai.RoleSystem, Content: sb.String()}
}
