package ctxmgr

import (
	"anyagent/pkg/ai"
	"strings"
)

const OpCompress OpType = "compress"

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
// (e.g. an LLM-generated summary) by executing a custom op via Track.Exec.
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
