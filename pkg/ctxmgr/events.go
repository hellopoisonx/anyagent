package ctxmgr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/logs"

	"go.uber.org/zap"
)

// Besides subscribing to the agent loop's domain events, a track accepts
// commands over the tenant bus — the asynchronous equivalent of the
// synchronous op constructors — and answers assemble queries with
// EventContextAssembled replies. Events carrying any other AgentID are
// ignored. Delivery is asynchronous: a command only takes effect once the
// bus worker runs the track's handler.

// EventSystem is the asynchronous form of SystemOp: the track executes a
// system op carrying the payload content.
const EventSystem bus.Type = "ctxmgr.system"

// EventCompress is the asynchronous form of the compress op: the track folds
// the current visible window into a new Head checkpoint.
const EventCompress bus.Type = "ctxmgr.compress"

// EventInject is the asynchronous form of InjectOp: the track executes an
// inject op whose produce runs at execution time against the current tip.
const EventInject bus.Type = "ctxmgr.inject"

// EventAssemble queries the chain; the track replies with
// EventContextAssembled.
const EventAssemble bus.Type = "ctxmgr.assemble"

// EventContextAssembled is the track's reply to an EventAssemble query,
// carrying an Assembled snapshot of the chain. It is published from a
// goroutine after the query is processed, so it is not FIFO-ordered against
// the requester's subsequent commands on the same queue; correlate via the
// trace ID.
const EventContextAssembled bus.Type = "ctxmgr.assembled"

// EventContextCheckpointed is published asynchronously whenever a Track
// commits a new Checkpoint onto its chain. Background sandbox checkpointers
// subscribe to snapshot gVisor containers without colliding with ctxmgr.*
// command/query probes.
const EventContextCheckpointed bus.Type = "checkpoint.context_updated"

// ContextCheckpointed is the payload of EventContextCheckpointed.
type ContextCheckpointed struct {
	CheckpointID uint64 `json:"checkpointID"`
	OpType       OpType `json:"opType"`
	Head         bool   `json:"head"`
}

// System is the payload of the EventSystem command. The role is system by
// construction, so only the content travels on the wire.
type System struct {
	Content string `json:"content"`
}

// Compress is the payload of the EventCompress command; it carries no data.
type Compress struct{}

// Inject is the payload of the EventInject command: the name of a producer
// registered on the track (Track.RegisterProducer). The producer runs at
// execution time under the track's write lock with the current tip, so the
// injected payload reflects chain state at injection time.
type Inject struct {
	Name string `json:"name"`
}

// Assemble is the payload of the EventAssemble query: Full selects the full
// agent-side history (Track.Inputs), false the LLM-visible window
// (Track.Visible).
type Assemble struct {
	Full bool `json:"full"`
}

// Assembled is the payload of the EventContextAssembled reply: a snapshot of
// the chain taken when the track processed the query. Inputs uses the
// kind-tagged envelope codec from pkg/ai.
type Assembled struct {
	Full   bool
	Inputs []ai.Input
}

type assembledJSON struct {
	Full   bool           `json:"full"`
	Inputs []ai.InputJSON `json:"inputs"`
}

// MarshalJSON encodes Inputs through the pkg/ai envelope codec.
func (a Assembled) MarshalJSON() ([]byte, error) {
	items, err := ai.EncodeInputs(a.Inputs)
	if err != nil {
		return nil, err
	}
	return json.Marshal(assembledJSON{Full: a.Full, Inputs: items})
}

// UnmarshalJSON decodes Inputs through the pkg/ai envelope codec.
func (a *Assembled) UnmarshalJSON(data []byte) error {
	var aj assembledJSON
	if err := json.Unmarshal(data, &aj); err != nil {
		return err
	}
	inputs, err := ai.DecodeInputs(aj.Inputs)
	if err != nil {
		return err
	}
	a.Full, a.Inputs = aj.Full, inputs
	return nil
}

// PublishSystem enqueues an EventSystem command for agentID's track.
func PublishSystem(ctx context.Context, b *bus.Bus, agentID, content string) (uint64, error) {
	return bus.Publish(b, ctx, EventSystem, agentID, System{Content: content})
}

// PublishCompress enqueues an EventCompress command for agentID's track.
func PublishCompress(ctx context.Context, b *bus.Bus, agentID string) (uint64, error) {
	return bus.Publish(b, ctx, EventCompress, agentID, Compress{})
}

// PublishInject enqueues an EventInject command for agentID's track; the
// track executes an inject op with the producer registered under name (see
// Track.RegisterProducer and InjectOp).
func PublishInject(ctx context.Context, b *bus.Bus, agentID, name string) (uint64, error) {
	return bus.Publish(b, ctx, EventInject, agentID, Inject{Name: name})
}

// PublishAssemble enqueues an EventAssemble query for agentID's track; the
// track replies with EventContextAssembled. Correlate request and reply via
// the trace ID (bus.WithTrace).
func PublishAssemble(ctx context.Context, b *bus.Bus, agentID string, full bool) (uint64, error) {
	return bus.Publish(b, ctx, EventAssemble, agentID, Assemble{Full: full})
}

// onSystemCommand executes a system op per EventSystem command from the
// bound agent. An empty content — valid only as a programming error, which
// the synchronous SystemOp rejects by panicking — is a handler error here.
func (t *Track) onSystemCommand(_ context.Context, e bus.Event[System]) error {
	if e.AgentID != t.id {
		return nil
	}
	if e.Payload.Content == "" {
		return errors.New("ctxmgr: system command: content must be non-empty")
	}
	t.Exec(SystemOp(e.Payload.Content))
	return nil
}

// onCompressCommand executes a compress op per EventCompress command from
// the bound agent.
func (t *Track) onCompressCommand(_ context.Context, e bus.Event[Compress]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.Exec(compressOp())
	return nil
}

// onInjectCommand executes an inject op per EventInject command from the
// bound agent, resolving the payload name against the track's producer
// registry. An unregistered name is a handler error and leaves the chain
// unchanged.
func (t *Track) onInjectCommand(_ context.Context, e bus.Event[Inject]) error {
	if e.AgentID != t.id {
		return nil
	}
	produce := t.producer(e.Payload.Name)
	if produce == nil {
		return fmt.Errorf("ctxmgr: inject command: unknown producer %q", e.Payload.Name)
	}
	t.Exec(InjectOp(produce))
	return nil
}

// onAssembleRequest snapshots the chain under the read lock — so the reply
// reflects state at query-processing time — and answers with an
// EventContextAssembled reply. The reply publishes from a new goroutine: it
// re-enters this agent's serial queue, and a Publish from within a handler
// would deadlock on a full queue (the worker blocking on send is the queue's
// only consumer). The request's trace ID propagates for correlation.
func (t *Track) onAssembleRequest(_ context.Context, e bus.Event[Assemble]) error {
	if e.AgentID != t.id {
		return nil
	}
	t.mu.RLock()
	inputs := foldChain(t.tip, e.Payload.Full)
	t.mu.RUnlock()
	go func() {
		ctx := bus.WithTrace(context.Background(), e.TraceID)
		if _, err := bus.Publish(t.b, ctx, EventContextAssembled, t.id,
			Assembled{Full: e.Payload.Full, Inputs: inputs}); err != nil {
			logs.Error("ctxmgr: assemble reply not published",
				zap.String("agent", t.id), zap.Error(err))
		}
	}()
	return nil
}
