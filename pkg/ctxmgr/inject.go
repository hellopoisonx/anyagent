package ctxmgr

import (
	"fmt"

	"anyagent/pkg/ai"
)

const OpInject OpType = "inject"

// InjectOp appends a dynamically injected checkpoint: produce runs when the
// track executes the op — under the write lock, with the current tip — so the
// payload reflects state at injection time, not at op construction. A produce
// returning nil injects nothing. A nil produce is a programming error and
// panics.
//
// The asynchronous form is the EventInject command (see events.go): the wire
// carries only a name, resolved against the track's producer registry, so
// late binding against chain state survives the bus round trip.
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

// RegisterProducer registers produce under name for EventInject commands
// (see events.go): a command carrying name makes the track execute
// InjectOp(produce). An empty name, a nil produce or a duplicate name is a
// programming error and panics.
func (t *Track) RegisterProducer(name string, produce func(prev *Checkpoint) ai.Input) {
	if name == "" || produce == nil {
		panic("ctxmgr: RegisterProducer: name must be non-empty and produce non-nil")
	}
	t.pmu.Lock()
	defer t.pmu.Unlock()
	if _, dup := t.producers[name]; dup {
		panic(fmt.Sprintf("ctxmgr: RegisterProducer: duplicate name %q", name))
	}
	t.producers[name] = produce
}

// producer returns the registered producer for name, or nil.
func (t *Track) producer(name string) func(prev *Checkpoint) ai.Input {
	t.pmu.RLock()
	defer t.pmu.RUnlock()
	return t.producers[name]
}
