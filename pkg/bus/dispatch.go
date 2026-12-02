package bus

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"anyagent/pkg/logs"
	"anyagent/pkg/telemetry"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

type busMetrics struct {
	eventsPublished metric.Int64Counter
	handlerCalls    metric.Int64Counter
	handlerDuration metric.Float64Histogram
	queueDepth      metric.Int64UpDownCounter
	calls           metric.Int64Counter
	callDuration    metric.Float64Histogram
}

func newBusMetrics() busMetrics {
	m := otel.Meter("anyagent/bus")
	eventsPublished, _ := m.Int64Counter("anyagent.bus.events.published", metric.WithDescription("Total bus events published"))
	handlerCalls, _ := m.Int64Counter("anyagent.bus.handler.calls", metric.WithDescription("Total bus subscriber handler invocations"))
	handlerDuration, _ := m.Float64Histogram("anyagent.bus.handler.duration", metric.WithUnit("s"), metric.WithDescription("Bus subscriber handler duration"))
	queueDepth, _ := m.Int64UpDownCounter("anyagent.bus.queue.depth", metric.WithDescription("Current queued events per tenant bus"))
	calls, _ := m.Int64Counter("anyagent.bus.calls", metric.WithDescription("Total bus request/reply RPC calls"))
	callDuration, _ := m.Float64Histogram("anyagent.bus.call.duration", metric.WithUnit("s"), metric.WithDescription("Bus request/reply RPC call duration"))
	return busMetrics{
		eventsPublished: eventsPublished,
		handlerCalls:    handlerCalls,
		handlerDuration: handlerDuration,
		queueDepth:      queueDepth,
		calls:           calls,
		callDuration:    callDuration,
	}
}

func (m busMetrics) recordCall(ctx context.Context, tenantID string, typ Type, status string, duration time.Duration) {
	attrs := metric.WithAttributes(
		attribute.String("anyagent.tenant_id", tenantLabel(tenantID)),
		attribute.String("bus.event.type", string(typ)),
		attribute.String("status", status),
	)
	cctx := context.WithoutCancel(ctx)
	m.calls.Add(cctx, 1, attrs)
	m.callDuration.Record(cctx, duration.Seconds(), attrs)
}

func tenantLabel(tenantID string) string {
	if tenantID == "" {
		return "unknown"
	}
	return tenantID
}

func isStreamDelta(typ Type) bool {
	return typ == "web.run.frame" || typ == "agent.model_delta"
}

const queueCapacity = 256

type queue struct {
	mu sync.Mutex
	ch chan rawEvent
}

type subscription struct {
	pattern string
	fn      func(rawEvent) error
}

type closeHook struct {
	fn func()
}

type closeHooks struct {
	mu     sync.Mutex
	closed bool
	hooks  []*closeHook
}

func (h *closeHooks) add(fn func()) func() {
	if fn == nil {
		return func() {}
	}
	entry := &closeHook{fn: fn}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		fn()
		return func() {}
	}
	h.hooks = append(h.hooks, entry)
	h.mu.Unlock()
	return func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		for i, cur := range h.hooks {
			if cur == entry {
				h.hooks = append(h.hooks[:i], h.hooks[i+1:]...)
				break
			}
		}
	}
}

func (h *closeHooks) close() []*closeHook {
	h.mu.Lock()
	h.closed = true
	hooks := h.hooks
	h.hooks = nil
	h.mu.Unlock()
	return hooks
}

type subTable struct {
	tenantID string
	metrics  busMetrics
	mu       sync.RWMutex
	subs     []*subscription
}

func (st *subTable) subscribe(pattern string, fn func(rawEvent) error) func() {
	s := &subscription{pattern: pattern, fn: fn}
	st.mu.Lock()
	st.subs = append(st.subs, s)
	st.mu.Unlock()
	return func() {
		st.mu.Lock()
		defer st.mu.Unlock()
		for i, sub := range st.subs {
			if sub == s {
				st.subs = append(st.subs[:i], st.subs[i+1:]...)
				break
			}
		}
	}
}

func (st *subTable) dispatch(e rawEvent) {
	st.mu.RLock()
	subs := make([]*subscription, len(st.subs))
	copy(subs, st.subs)
	st.mu.RUnlock()
	for _, s := range subs {
		if match(s.pattern, e.Type) {
			st.invokeSub(s, e)
		}
	}
}

func (st *subTable) invokeSub(s *subscription, e rawEvent) {
	start := time.Now()
	status := "ok"
	defer func() {
		if r := recover(); r != nil {
			status = "panic"
			logs.Error("bus: handler panic",
				zap.String("anyagent.tenant_id", tenantLabel(st.tenantID)),
				zap.String("pattern", s.pattern),
				zap.String("type", string(e.Type)), zap.String("agent", e.AgentID),
				zap.Uint64("seq", e.Seq), zap.Duration("elapsed", time.Since(start)),
				zap.Any("panic", r))
		}
		attrs := metric.WithAttributes(
			attribute.String("anyagent.tenant_id", tenantLabel(st.tenantID)),
			attribute.String("bus.event.type", string(e.Type)),
			attribute.String("status", status),
		)
		st.metrics.handlerCalls.Add(context.Background(), 1, attrs)
		st.metrics.handlerDuration.Record(context.Background(), time.Since(start).Seconds(), attrs)
	}()
	err := s.fn(e)
	if err != nil {
		status = "error"
		logs.Warn("bus: handler failed",
			zap.String("anyagent.tenant_id", tenantLabel(st.tenantID)),
			zap.String("pattern", s.pattern),
			zap.String("type", string(e.Type)), zap.String("agent", e.AgentID),
			zap.Uint64("seq", e.Seq), zap.String("correlation_id", e.CorrelationID),
			zap.Duration("elapsed", time.Since(start)),
			zap.Error(err))
		return
	}
	if !isStreamDelta(e.Type) {
		logs.Debug("bus: handler done",
			zap.String("anyagent.tenant_id", tenantLabel(st.tenantID)),
			zap.String("pattern", s.pattern),
			zap.String("type", string(e.Type)), zap.String("agent", e.AgentID),
			zap.Uint64("seq", e.Seq), zap.String("correlation_id", e.CorrelationID),
			zap.Duration("elapsed", time.Since(start)))
	}
}

type dispatcher struct {
	tenantID string
	metrics  busMetrics
	mu       sync.RWMutex
	seq      atomic.Uint64
	queues   map[string]*queue
	closed   atomic.Bool
	closing  chan struct{}
	done     chan struct{}

	subs subTable

	wg    sync.WaitGroup
	hooks closeHooks
}

func newDispatcher(tenantID string) *dispatcher {
	m := newBusMetrics()
	return &dispatcher{
		tenantID: tenantID,
		metrics:  m,
		queues:   make(map[string]*queue),
		closing:  make(chan struct{}),
		done:     make(chan struct{}),
		subs:     subTable{tenantID: tenantID, metrics: m},
	}
}

func (d *dispatcher) recordPublish(ctx context.Context, typ Type, status string) {
	d.metrics.eventsPublished.Add(context.WithoutCancel(ctx), 1, metric.WithAttributes(
		attribute.String("anyagent.tenant_id", tenantLabel(d.tenantID)),
		attribute.String("bus.event.type", string(typ)),
		attribute.String("status", status),
	))
}

func (d *dispatcher) recordCall(ctx context.Context, typ Type, status string, duration time.Duration) {
	d.metrics.recordCall(ctx, d.tenantID, typ, status, duration)
}

// acquireQueue returns the agent's queue together with an unlock func that
// releases d.mu.RLock. Callers must invoke unlock() when ok is true.
func (d *dispatcher) acquireQueue(agentID string) (*queue, func(), bool) {
	d.mu.RLock()
	if d.closed.Load() {
		d.mu.RUnlock()
		return nil, nil, false
	}
	if q, ok := d.queues[agentID]; ok {
		return q, d.mu.RUnlock, true
	}
	d.mu.RUnlock()

	d.mu.Lock()
	if d.closed.Load() {
		d.mu.Unlock()
		return nil, nil, false
	}
	q, ok := d.queues[agentID]
	if !ok {
		q = &queue{ch: make(chan rawEvent, queueCapacity)}
		d.queues[agentID] = q
		d.wg.Add(1)
		go d.worker(q)
	}
	d.mu.Unlock()

	d.mu.RLock()
	if d.closed.Load() {
		d.mu.RUnlock()
		return nil, nil, false
	}
	return q, d.mu.RUnlock, true
}

func (d *dispatcher) publish(ctx context.Context, typ Type, agentID, correlationID string, payload json.RawMessage) (uint64, error) {
	q, unlock, ok := d.acquireQueue(agentID)
	if !ok {
		d.recordPublish(ctx, typ, "closed")
		return 0, ErrClosed
	}
	defer unlock()
	q.mu.Lock()
	defer q.mu.Unlock()
	if d.closed.Load() {
		d.recordPublish(ctx, typ, "closed")
		return 0, ErrClosed
	}

	ev := rawEvent{
		Seq:           d.seq.Add(1),
		Type:          typ,
		AgentID:       agentID,
		CorrelationID: correlationID,
		TraceContext:  telemetry.InjectMap(ctx),
		Time:          time.Now(),
		Payload:       payload,
	}
	select {
	case q.ch <- ev:
		tid := tenantLabel(d.tenantID)
		d.recordPublish(ctx, typ, "ok")
		d.metrics.queueDepth.Add(ctx, 1, metric.WithAttributes(attribute.String("anyagent.tenant_id", tid)))
		if !isStreamDelta(typ) {
			if span := trace.SpanFromContext(ctx); span.IsRecording() {
				span.AddEvent("bus.publish", trace.WithAttributes(
					attribute.String("anyagent.tenant_id", tid),
					attribute.String("bus.event.type", string(typ)),
					attribute.String("anyagent.agent_id", agentID),
					attribute.Int64("bus.seq", int64(ev.Seq)),
					attribute.Int("bus.payload.bytes", len(payload)),
				))
			}
			logs.Info("bus: event published",
				logs.TraceField(ctx),
				zap.String("anyagent.tenant_id", tid),
				zap.String("type", string(typ)), zap.String("agent", agentID),
				zap.Uint64("seq", ev.Seq), zap.String("correlation_id", ev.CorrelationID),
				zap.Int("payload_bytes", len(payload)))
		}
		return ev.Seq, nil
	case <-d.closing:
		d.recordPublish(ctx, typ, "closed")
		return 0, ErrClosed
	case <-ctx.Done():
		d.recordPublish(ctx, typ, "canceled")
		return 0, ctx.Err()
	}
}

func (d *dispatcher) close() error {
	if d.closed.Swap(true) {
		<-d.done
		return nil
	}
	close(d.closing)
	d.mu.Lock()
	for _, q := range d.queues {
		close(q.ch)
	}
	d.mu.Unlock()
	d.wg.Wait()
	hooks := d.hooks.close()
	close(d.done)
	for _, h := range hooks {
		h.fn()
	}
	return nil
}

func (d *dispatcher) addCloseHook(fn func()) func() {
	return d.hooks.add(fn)
}

func (d *dispatcher) worker(q *queue) {
	defer d.wg.Done()
	tidAttr := metric.WithAttributes(attribute.String("anyagent.tenant_id", tenantLabel(d.tenantID)))
	for e := range q.ch {
		d.metrics.queueDepth.Add(context.Background(), -1, tidAttr)
		d.subs.dispatch(e)
	}
}

func (d *dispatcher) subscribe(ctx context.Context, pattern string, fn func(rawEvent) error) (func(), error) {
	if err := ctx.Err(); err != nil {
		return func() {}, err
	}
	d.mu.RLock()
	if d.closed.Load() {
		d.mu.RUnlock()
		return func() {}, ErrClosed
	}
	unsub := d.subs.subscribe(pattern, fn)
	d.mu.RUnlock()
	return unsub, nil
}

type fifo[T any] struct {
	mu     sync.Mutex
	items  []T
	head   int
	closed bool
	ready  chan struct{}
}

func newFIFO[T any]() *fifo[T] {
	return &fifo[T]{ready: make(chan struct{}, 1)}
}

func (f *fifo[T]) push(v T) bool {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return false
	}
	f.items = append(f.items, v)
	select {
	case f.ready <- struct{}{}:
	default:
	}
	f.mu.Unlock()
	return true
}

func (f *fifo[T]) pop() (T, bool) {
	for {
		f.mu.Lock()
		if f.head < len(f.items) {
			v := f.items[f.head]
			var zero T
			f.items[f.head] = zero
			f.head++
			if f.head >= 64 && f.head*2 >= len(f.items) {
				n := copy(f.items, f.items[f.head:])
				f.items = f.items[:n]
				f.head = 0
			}
			f.mu.Unlock()
			return v, true
		}
		if f.closed {
			f.mu.Unlock()
			var zero T
			return zero, false
		}
		f.mu.Unlock()
		<-f.ready
	}
}

func (f *fifo[T]) close() {
	f.mu.Lock()
	if !f.closed {
		f.closed = true
		close(f.ready)
	}
	f.mu.Unlock()
}

func match(pattern string, typ Type) bool {
	switch {
	case pattern == "*":
		return true
	case strings.HasSuffix(pattern, "*"):
		return strings.HasPrefix(string(typ), strings.TrimSuffix(pattern, "*"))
	default:
		return pattern == string(typ)
	}
}
