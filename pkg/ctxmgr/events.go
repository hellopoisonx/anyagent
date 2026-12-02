package ctxmgr

import (
	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr/event"
)

const (
	OpSystem       = event.OpSystem
	OpSkills       = event.OpSkills
	OpUser         = event.OpUser
	OpModel        = event.OpModel
	OpToolResult   = event.OpToolResult
	OpNotification = event.OpNotification
	OpCompress     = event.OpCompress
	OpInject       = event.OpInject
)

// EventContextCheckpointed is published asynchronously whenever a Track
// commits a new Checkpoint onto its chain. Background sandbox checkpointers
// subscribe to snapshot gVisor containers.
const EventContextCheckpointed bus.Type = event.EventContextCheckpointed

type ContextCheckpointed = event.ContextCheckpointed
