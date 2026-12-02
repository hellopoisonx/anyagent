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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"anyagent/pkg/logs"
	"anyagent/pkg/telemetry"

	"go.uber.org/zap"
)

// Type is an event type. Dot-separated namespace, by convention
// "component.action" (e.g. "agent.user_input").
type Type string

var (
	ErrClosed           = errors.New("bus: closed")
	ErrUnauthenticated  = errors.New("bus: unauthenticated")
	ErrPermissionDenied = errors.New("bus: permission denied")
	ErrInvalidArgument  = errors.New("bus: invalid argument")
)

type Event[T any] struct {
	Seq           uint64 // per-Bus monotonic, assigned atomically at Publish
	Type          Type
	AgentID       string // empty = tenant-level event
	CorrelationID string
	Time          time.Time
	Payload       T
}

type rawEvent struct {
	Seq           uint64
	Type          Type
	AgentID       string
	CorrelationID string
	TraceContext  map[string]string
	Time          time.Time
	Payload       json.RawMessage
}

// Handler processes one event. Returned errors are logged and do not affect
// other subscribers or the bus. Delivery is asynchronous: ctx is a
// non-cancellable background context carrying the publisher's propagated
// CorrelationID and W3C trace context, while the publisher's own context only
// bounds enqueue blocking.
type Handler[T any] func(ctx context.Context, e Event[T]) error

type transport interface {
	publish(ctx context.Context, typ Type, agentID, correlationID string, payload json.RawMessage) (uint64, error)
	subscribe(ctx context.Context, pattern string, fn func(rawEvent) error) (func(), error)
	addCloseHook(fn func()) func()
	close() error
	recordCall(ctx context.Context, typ Type, status string, duration time.Duration)
}

// Bus is one isolated publish/subscribe instance. Create with New (in-process)
// or DialTenant / DialRemoteManager (remote gRPC); safe for concurrent use.
type Bus struct {
	t transport
}

func New() *Bus { return &Bus{t: newDispatcher("")} }

// Close stops the bus: all queues are closed, workers drain pending events
// and exit. Idempotent; always returns nil. Publish after Close returns
// ErrClosed. A Publish blocked on a full queue must complete or its context
// be cancelled before Close can proceed.
func (b *Bus) Close() error { return b.t.close() }

// OnClose registers fn to run once after the bus finishes draining on Close.
// If the bus is already closed, fn runs immediately and a no-op func is returned.
// Otherwise the returned func unregisters fn if called before Close.
func (b *Bus) OnClose(fn func()) func() { return b.t.addCloseHook(fn) }

func (b *Bus) RecordCall(ctx context.Context, typ Type, status string, d time.Duration) {
	b.t.recordCall(ctx, typ, status, d)
}

// NewHexID generates n random bytes encoded as 2*n lowercase hex characters.
func NewHexID(n int) string {
	if n <= 0 {
		panic("bus: NewHexID: n must be > 0")
	}
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func NewCorrelationID() string {
	return NewHexID(16)
}

// Publish marshals payload (a marshal failure is returned without
// enqueueing), assigns the next per-bus sequence number and enqueues onto
// agentID's serial queue, created on first use. It blocks while the queue is
// full until space frees or ctx is cancelled (then returns ctx.Err()).
// CorrelationID is taken from ctx via WithCorrelationID; use Subscribe to receive.
func Publish[T any](ctx context.Context, b *Bus, typ Type, agentID string, payload T) (uint64, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("bus: marshal payload for %q: %w", typ, err)
	}
	return b.t.publish(ctx, typ, agentID, CorrelationIDFrom(ctx), data)
}

// PublishRaw publishes pre-encoded JSON bytes onto agentID's queue, preserving
// CorrelationID from ctx. Used by cross-sandbox bus bridges to forward events
// without re-encoding payloads.
func PublishRaw(ctx context.Context, b *Bus, typ Type, agentID string, payload json.RawMessage) (uint64, error) {
	if len(payload) == 0 {
		payload = json.RawMessage("null")
	}
	return b.t.publish(ctx, typ, agentID, CorrelationIDFrom(ctx), payload)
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
func Subscribe[T any](ctx context.Context, b *Bus, pattern string, h Handler[T]) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	fn := func(e rawEvent) error {
		var p T
		if err := json.Unmarshal(e.Payload, &p); err != nil {
			logs.Error("bus: subscriber decode failed; skipping handler",
				zap.String("type", string(e.Type)), zap.String("agent", e.AgentID),
				zap.Uint64("seq", e.Seq), zap.Error(err))
			return nil
		}
		hCtx := WithCorrelationID(context.Background(), e.CorrelationID)
		if len(e.TraceContext) > 0 {
			hCtx = telemetry.ExtractMap(hCtx, e.TraceContext)
		}
		return h(hCtx, Event[T]{
			Seq:           e.Seq,
			Type:          e.Type,
			AgentID:       e.AgentID,
			CorrelationID: e.CorrelationID,
			Time:          e.Time,
			Payload:       p,
		})
	}
	return b.t.subscribe(ctx, pattern, fn)
}

type correlationIDKey struct{}

// WithCorrelationID returns a context carrying correlationID; Publish records it
// on the event as CorrelationID for request/run correlation.
func WithCorrelationID(ctx context.Context, correlationID string) context.Context {
	return context.WithValue(ctx, correlationIDKey{}, correlationID)
}

func CorrelationIDFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	id, _ := ctx.Value(correlationIDKey{}).(string)
	return id
}

// ValidateTenantID ensures tenantID is a non-empty single path/key segment
// without separators, traversal tokens, or ASCII control characters.
func ValidateTenantID(tenantID string) error {
	if tenantID == "" || tenantID == "." || tenantID == ".." {
		return fmt.Errorf("%w: invalid tenant_id %q", ErrInvalidArgument, tenantID)
	}
	if strings.ContainsAny(tenantID, "/\\") || strings.Contains(tenantID, "..") {
		return fmt.Errorf("%w: invalid tenant_id %q", ErrInvalidArgument, tenantID)
	}
	for i := 0; i < len(tenantID); i++ {
		if b := tenantID[i]; b < 0x20 || b == 0x7f {
			return fmt.Errorf("%w: invalid tenant_id %q", ErrInvalidArgument, tenantID)
		}
	}
	return nil
}
