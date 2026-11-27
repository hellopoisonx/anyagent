package bus

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"anyagent/pkg/logs"

	"go.uber.org/zap"
)

// queueCapacity is the per-agent queue capacity; Publish blocks once full.
const queueCapacity = 256

type queue struct {
	ch chan rawEvent
}

type subscription struct {
	pattern string
	fn      func(rawEvent) error
}

type dispatcher struct {
	mu     sync.Mutex // guards queues and closed; held across enqueue
	seq    atomic.Uint64
	queues map[string]*queue // key = AgentID; "" = tenant-level
	closed bool

	subMu sync.RWMutex // guards subs
	subs  []*subscription

	wg      sync.WaitGroup // queue workers
	onClose []func()
}

func newDispatcher() *dispatcher {
	return &dispatcher{queues: make(map[string]*queue)}
}

// publish enqueues ev onto agentID's queue. d.mu is held across the send so
// Close can never close a channel with an in-flight sender.
func (d *dispatcher) publish(ctx context.Context, typ Type, agentID string, payload json.RawMessage) (uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return 0, ErrClosed
	}
	q, ok := d.queues[agentID]
	if !ok {
		q = &queue{ch: make(chan rawEvent, queueCapacity)}
		d.queues[agentID] = q
		d.wg.Add(1)
		go d.worker(q)
	}
	ev := rawEvent{
		Seq:     d.seq.Add(1),
		Type:    typ,
		AgentID: agentID,
		TraceID: traceFrom(ctx),
		Time:    time.Now(),
		Payload: payload,
	}
	select {
	case q.ch <- ev:
		logs.Info("bus: event published",
			zap.String("type", string(typ)), zap.String("agent", agentID),
			zap.Uint64("seq", ev.Seq), zap.String("trace", ev.TraceID),
			zap.Int("payload_bytes", len(payload)))
		return ev.Seq, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

// close stops all workers after draining pending events. Idempotent.
func (d *dispatcher) close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	for _, q := range d.queues {
		close(q.ch)
	}
	hooks := d.onClose
	d.onClose = nil
	d.mu.Unlock()
	d.wg.Wait()
	for _, fn := range hooks {
		fn()
	}
	return nil
}

func (d *dispatcher) addCloseHook(fn func()) {
	if fn == nil {
		return
	}
	d.mu.Lock()
	closed := d.closed
	if !closed {
		d.onClose = append(d.onClose, fn)
	}
	d.mu.Unlock()
	if closed {
		fn()
	}
}

func (d *dispatcher) worker(q *queue) {
	defer d.wg.Done()
	for e := range q.ch {
		d.dispatch(e)
	}
}

// dispatch snapshots the subscription table and invokes every matching
// subscriber in registration order. Decode failures are logged and skipped
// inside the subscription closure; handler errors and panics are contained
// here so a single faulty subscriber never blocks the bus or others.
func (d *dispatcher) dispatch(e rawEvent) {
	for _, s := range d.snapshotSubs() {
		if match(s.pattern, e.Type) {
			d.invoke(s, e)
		}
	}
}

func (d *dispatcher) invoke(s *subscription, e rawEvent) {
	start := time.Now()
	defer func() {
		if r := recover(); r != nil {
			logs.Error("bus: handler panic",
				zap.String("pattern", s.pattern),
				zap.String("type", string(e.Type)), zap.String("agent", e.AgentID),
				zap.Uint64("seq", e.Seq), zap.Duration("elapsed", time.Since(start)),
				zap.Any("panic", r))
		}
	}()
	err := s.fn(e)
	logs.Info("bus: handler done",
		zap.String("pattern", s.pattern),
		zap.String("type", string(e.Type)), zap.String("agent", e.AgentID),
		zap.Uint64("seq", e.Seq), zap.String("trace", e.TraceID),
		zap.Duration("elapsed", time.Since(start)),
		zap.Error(err))
}

func (d *dispatcher) subscribe(pattern string, fn func(rawEvent) error) func() {
	s := &subscription{pattern: pattern, fn: fn}
	d.subMu.Lock()
	d.subs = append(d.subs, s)
	d.subMu.Unlock()
	return func() {
		d.subMu.Lock()
		defer d.subMu.Unlock()
		for i, sub := range d.subs {
			if sub == s {
				d.subs = append(d.subs[:i], d.subs[i+1:]...)
				break
			}
		}
	}
}

func (d *dispatcher) snapshotSubs() []*subscription {
	d.subMu.RLock()
	defer d.subMu.RUnlock()
	out := make([]*subscription, len(d.subs))
	copy(out, d.subs)
	return out
}

// match reports whether an event of type typ reaches a subscriber
// registered with pattern.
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
