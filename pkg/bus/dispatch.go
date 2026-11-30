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

type closeHook struct {
	fn func()
}

// subTable holds local pattern subscriptions and invokes matching handlers
// sequentially with panic and error isolation. Shared by in-process dispatcher
// and remote gRPC clientTransport.
type subTable struct {
	mu   sync.RWMutex
	subs []*subscription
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
			invokeSub(s, e)
		}
	}
}

func invokeSub(s *subscription, e rawEvent) {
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

type dispatcher struct {
	mu     sync.Mutex // guards queues, closed, onClose; held across enqueue
	seq    atomic.Uint64
	queues map[string]*queue // key = AgentID; "" = tenant-level
	closed bool
	done   chan struct{}

	subs subTable

	wg      sync.WaitGroup // queue workers
	onClose []*closeHook
}

func newDispatcher() *dispatcher {
	return &dispatcher{
		queues: make(map[string]*queue),
		done:   make(chan struct{}),
	}
}

// publish enqueues ev onto agentID's queue. d.mu is held across the send so
// Close can never close a channel with an in-flight sender.
func (d *dispatcher) publish(ctx context.Context, typ Type, agentID, traceID string, payload json.RawMessage) (uint64, error) {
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
		TraceID: traceID,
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
		<-d.done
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
	close(d.done)
	for _, h := range hooks {
		h.fn()
	}
	return nil
}

func (d *dispatcher) addCloseHook(fn func()) func() {
	if fn == nil {
		return func() {}
	}
	h := &closeHook{fn: fn}
	d.mu.Lock()
	closed := d.closed
	if !closed {
		d.onClose = append(d.onClose, h)
	}
	d.mu.Unlock()
	if closed {
		fn()
		return func() {}
	}
	return func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		for i, cur := range d.onClose {
			if cur == h {
				d.onClose = append(d.onClose[:i], d.onClose[i+1:]...)
				break
			}
		}
	}
}

func (d *dispatcher) worker(q *queue) {
	defer d.wg.Done()
	for e := range q.ch {
		d.subs.dispatch(e)
	}
}

func (d *dispatcher) subscribe(pattern string, fn func(rawEvent) error) func() {
	return d.subs.subscribe(pattern, fn)
}

// fifo is an unbounded, non-blocking-push FIFO queue that drains pending items
// on close. Used on gRPC stream boundaries so network readers/dispatchers never
// deadlock against re-entrant subscriber handlers.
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
