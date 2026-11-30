// Package bus provides a generic multi-tenant publish/subscribe event bus
// supporting both in-process execution and Connect-Go gRPC Server-Client (SC)
// remoting across tenant sandboxes (e.g. per-tenant gVisor containers).
//
// Delivery is asynchronous: Publish marshals the payload, assigns the next
// sequence number and enqueues onto the AgentID's serial queue (strict FIFO
// per agent, parallel across agents); handlers run on queue worker
// goroutines. A single faulty handler never affects other subscribers or the
// bus. Buses are isolated per tenant via Manager or server-pinned gRPC streams.
package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"anyagent/pkg/logs"

	"go.uber.org/zap"
)

// Type is an event type. Dot-separated namespace, by convention
// "component.action" (e.g. "agent.user_input").
type Type string

// ErrClosed is returned by Publish after the Bus has been closed.
var ErrClosed = errors.New("bus: closed")

// Event is the strongly-typed event delivered to a Handler; Payload is
// decoded into the subscriber-declared type T.
type Event[T any] struct {
	Seq     uint64 // per-Bus monotonic, assigned atomically at Publish
	Type    Type
	AgentID string // empty = tenant-level event
	TraceID string // observability correlation ID, injected via WithTrace
	Time    time.Time
	Payload T
}

// rawEvent is the internal envelope used for queueing and dispatch; the
// payload stays encoded until a subscriber decodes it into its own type.
type rawEvent struct {
	Seq     uint64
	Type    Type
	AgentID string
	TraceID string
	Time    time.Time
	Payload json.RawMessage
}

// Handler processes one event. Returned errors are logged and do not affect
// other subscribers or the bus. ctx is always context.Background(): delivery
// is asynchronous, so the publisher's context only bounds enqueue blocking,
// not handler execution.
type Handler[T any] func(ctx context.Context, e Event[T]) error

type transport interface {
	publish(ctx context.Context, typ Type, agentID, traceID string, payload json.RawMessage) (uint64, error)
	subscribe(pattern string, fn func(rawEvent) error) func()
	addCloseHook(fn func()) func()
	close() error
}

// Bus is one isolated publish/subscribe instance. Create with New (in-process)
// or NewClientBus / DialTenant (remote gRPC); safe for concurrent use.
type Bus struct {
	t transport
}

// New creates a running in-process Bus.
func New() *Bus { return &Bus{t: newDispatcher()} }

// Close stops the bus: all queues are closed, workers drain pending events
// and exit. Idempotent; always returns nil. Publish after Close returns
// ErrClosed. A Publish blocked on a full queue must complete or its context
// be cancelled before Close can proceed.
func (b *Bus) Close() error      { return b.t.close() }
func (b *Bus) OnClose(fn func()) { _ = b.t.addCloseHook(fn) }

// Publish marshals payload (a marshal failure is returned without
// enqueueing), assigns the next per-bus sequence number and enqueues onto
// agentID's serial queue, created on first use. It blocks while the queue is
// full until space frees or ctx is cancelled (then returns ctx.Err()).
// TraceID is taken from ctx via WithTrace; use Subscribe to receive.
func Publish[T any](b *Bus, ctx context.Context, typ Type, agentID string, payload T) (uint64, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("bus: marshal payload for %q: %w", typ, err)
	}
	return b.t.publish(ctx, typ, agentID, traceFrom(ctx), data)
}

// PublishRaw publishes pre-encoded JSON bytes onto agentID's queue, preserving
// TraceID from ctx. Used by cross-sandbox bus bridges to forward events
// without re-encoding payloads.
func PublishRaw(b *Bus, ctx context.Context, typ Type, agentID string, payload json.RawMessage) (uint64, error) {
	if len(payload) == 0 {
		payload = json.RawMessage("null")
	}
	return b.t.publish(ctx, typ, agentID, traceFrom(ctx), payload)
}

// Subscribe registers h for events matching pattern: an exact Type string,
// "*" for all, or a prefix wildcard like "agent.*" (trailing "*"). The
// payload is json.Unmarshal-ed into T; a decode failure (a publish/subscribe
// type mismatch, i.e. a programming error) is logged and skips that handler
// without affecting other subscribers. The returned function unsubscribes
// and is idempotent.
//
// Audit/observability components can subscribe with T = json.RawMessage,
// which decodes identically and yields the original bytes.
func Subscribe[T any](b *Bus, pattern string, h Handler[T]) func() {
	fn := func(e rawEvent) error {
		var p T
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			logs.Error("bus: subscriber decode failed; skipping handler",
				zap.String("type", string(e.Type)), zap.String("agent", e.AgentID),
				zap.Uint64("seq", e.Seq), zap.Error(err))
			return nil
		}
		return h(context.Background(), Event[T]{
			Seq:     e.Seq,
			Type:    e.Type,
			AgentID: e.AgentID,
			TraceID: e.TraceID,
			Time:    e.Time,
			Payload: p,
		})
	}
	return b.t.subscribe(pattern, fn)
}

type traceIDKey struct{}

// WithTrace returns a context carrying traceID; Publish records it on the
// event as TraceID for observability correlation.
func WithTrace(ctx context.Context, traceID string) context.Context {
	return context.WithValue(ctx, traceIDKey{}, traceID)
}

func traceFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(traceIDKey{}).(string)
	return v
}

type busContextKey struct{}

func WithBus(ctx context.Context, b *Bus) context.Context {
	return context.WithValue(ctx, busContextKey{}, b)
}

func FromContext(ctx context.Context) (*Bus, bool) {
	if ctx == nil {
		return nil, false
	}
	b, ok := ctx.Value(busContextKey{}).(*Bus)
	return b, ok && b != nil
}
