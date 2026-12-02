// Package event defines lightweight, zero-dependency context-checkpoint event
// contracts shared between pkg/ctxmgr, pkg/checkpoint, and pkg/sandbox without
// pulling the agent runtime into infrastructure packages.
package event

// OpType identifies the kind of checkpoint operation recorded on a Track.
type OpType string

const (
	OpSystem       OpType = "system"
	OpSkills       OpType = "skills"
	OpUser         OpType = "user"
	OpModel        OpType = "model"
	OpToolResult   OpType = "tool_result"
	OpNotification OpType = "notification"
	OpCompress     OpType = "compress"
	OpInject       OpType = "inject"
)

// EventContextCheckpointed is the bus event type published whenever a Track
// commits a new Checkpoint onto its chain.
const EventContextCheckpointed = "checkpoint.context_updated"

// ContextCheckpointed is the bus payload published for EventContextCheckpointed.
type ContextCheckpointed struct {
	CheckpointID  uint64 `json:"checkpointID"`
	OpType        OpType `json:"opType"`
	Head          bool   `json:"head"`
	CorrelationID string `json:"correlationID,omitempty"`
}
