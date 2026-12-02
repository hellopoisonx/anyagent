package builtin

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
)

const (
	maxMailboxEntries  = 256
	mailboxSyncTimeout = 2 * time.Second
)

type MailboxEntry struct {
	Seq     uint64                `json:"seq"`
	Message resource.AgentMessage `json:"message"`
}

type busMailbox struct {
	b         *bus.Bus
	ready     chan struct{}
	attachErr error
	closeOnce sync.Once

	mu          sync.Mutex
	byAgent     map[string][]MailboxEntry
	maxSeq      map[string]uint64
	notify      chan struct{}
	unsub       func()
	removeClose func()
	closed      bool
}

var (
	mailboxMu sync.Mutex
	mailboxes = map[*bus.Bus]*busMailbox{}
)

// AttachMailbox subscribes an in-memory mailbox tracker to EventAgentMessage
// on b and returns an idempotent detach function. Reuses any existing tracker
// attached to b; closing b also detaches and releases the tracker.
func AttachMailbox(b *bus.Bus) (func(), error) {
	if b == nil {
		return nil, fmt.Errorf("%w: nil bus", resource.ErrUnavailable)
	}
	mb, err := ensureMailboxOnBus(context.Background(), b)
	if err != nil {
		return nil, err
	}
	return mb.detach, nil
}

type agentResolver struct{}

func (agentResolver) Type() string { return resource.TypeAgent }

func requireAgentBus(ctx context.Context) (*bus.Bus, error) {
	b, ok := resource.BusFrom(ctx)
	if !ok {
		return nil, fmt.Errorf("%w: agent link requires bus in context", resource.ErrUnavailable)
	}
	return b, nil
}

func (agentResolver) resolveMailbox(ctx context.Context, link resource.Link) ([]MailboxEntry, resource.Result, error) {
	targetID, topic, err := parseAgentPath(link)
	if err != nil {
		return nil, resource.Result{}, err
	}
	limit, _, err := link.QueryInt("limit")
	if err != nil {
		return nil, resource.Result{}, err
	}
	mb, err := ensureMailbox(ctx)
	if err != nil {
		return nil, resource.Result{}, err
	}

	entries := mb.load(targetID, topic, limit)
	lines := make([]string, 0, len(entries))
	for _, entry := range entries {
		m := entry.Message
		from := m.From
		if from == "" {
			from = "unknown"
		}
		if m.Topic != "" {
			lines = append(lines, fmt.Sprintf("[%d] %s (%s): %s", entry.Seq, from, m.Topic, m.Content))
		} else {
			lines = append(lines, fmt.Sprintf("[%d] %s: %s", entry.Seq, from, m.Content))
		}
	}
	content := "(no messages)"
	if len(lines) > 0 {
		content = strings.Join(lines, "\n")
	}
	return entries, resource.Result{
		Link:    link,
		Content: content,
		Meta: map[string]any{
			"agentID":  targetID,
			"topic":    topic,
			"count":    len(entries),
			"messages": entries,
		},
	}, nil
}

func (r agentResolver) Resolve(ctx context.Context, link resource.Link) (resource.Result, error) {
	_, res, err := r.resolveMailbox(ctx, link)
	return res, err
}

func (agentResolver) Write(ctx context.Context, link resource.Link, content string) (resource.Result, error) {
	b, err := requireAgentBus(ctx)
	if err != nil {
		return resource.Result{}, err
	}
	targetID, topic, err := parseAgentPath(link)
	if err != nil {
		return resource.Result{}, err
	}
	mb, err := ensureMailboxOnBus(ctx, b)
	if err != nil {
		return resource.Result{}, err
	}
	msg := resource.AgentMessage{
		From:    resource.AgentIDFrom(ctx),
		To:      targetID,
		Topic:   topic,
		Content: content,
		SentAt:  time.Now().UTC(),
	}
	seq, err := bus.Publish(ctx, b, resource.EventAgentMessage, targetID, msg)
	if err != nil {
		return resource.Result{}, err
	}
	mb.waitSeq(ctx, targetID, seq)
	return resource.Result{
		Link:    link,
		Content: fmt.Sprintf("delivered message seq=%d to agent %s", seq, targetID),
		Meta: map[string]any{
			"seq":   seq,
			"from":  msg.From,
			"to":    targetID,
			"topic": topic,
		},
	}, nil
}

func (r agentResolver) Grep(ctx context.Context, link resource.Link, req resource.GrepRequest) (resource.Result, error) {
	re, err := compileGrepRegexp(req)
	if err != nil {
		return resource.Result{}, err
	}
	entries, res, err := r.resolveMailbox(ctx, link)
	if err != nil {
		return resource.Result{}, err
	}
	if len(entries) == 0 {
		return formatGrepResult(link, nil, false, res.Meta), nil
	}
	return grepContent(link, res.Content, re, res.Meta)
}

func parseAgentPath(link resource.Link) (targetID, topic string, err error) {
	trimmed := strings.TrimPrefix(link.Path, "/")
	if trimmed == "" {
		return "", "", fmt.Errorf("%w: empty agent id in %q", resource.ErrInvalidLink, link.Raw)
	}
	targetID, topic, _ = strings.Cut(trimmed, "/")
	if targetID == "" {
		return "", "", fmt.Errorf("%w: empty agent id in %q", resource.ErrInvalidLink, link.Raw)
	}
	if topic == "" {
		topic = link.Query.Get("topic")
	}
	return targetID, topic, nil
}

func ensureMailbox(ctx context.Context) (*busMailbox, error) {
	b, err := requireAgentBus(ctx)
	if err != nil {
		return nil, err
	}
	return ensureMailboxOnBus(ctx, b)
}

func ensureMailboxOnBus(ctx context.Context, b *bus.Bus) (*busMailbox, error) {
	mailboxMu.Lock()
	if mb := mailboxes[b]; mb != nil {
		mailboxMu.Unlock()
		<-mb.ready
		if mb.attachErr != nil {
			return nil, mb.attachErr
		}
		return mb, nil
	}
	mb := &busMailbox{
		b:       b,
		ready:   make(chan struct{}),
		byAgent: map[string][]MailboxEntry{},
		maxSeq:  map[string]uint64{},
		notify:  make(chan struct{}),
	}
	mailboxes[b] = mb
	mailboxMu.Unlock()

	unsub, err := bus.Subscribe(ctx, b, string(resource.EventAgentMessage), func(_ context.Context, e bus.Event[resource.AgentMessage]) error {
		targetID := e.AgentID
		if targetID == "" {
			targetID = e.Payload.To
		}
		if targetID == "" {
			return nil
		}
		mb.record(targetID, MailboxEntry{Seq: e.Seq, Message: e.Payload})
		return nil
	})
	if err != nil {
		mailboxMu.Lock()
		if mailboxes[b] == mb {
			delete(mailboxes, b)
		}
		mailboxMu.Unlock()
		mb.attachErr = err
		close(mb.ready)
		return nil, err
	}
	mb.mu.Lock()
	mb.unsub = unsub
	alreadyClosed := mb.closed
	mb.mu.Unlock()
	if alreadyClosed {
		unsub()
	} else {
		removeClose := b.OnClose(mb.detach)
		mb.mu.Lock()
		if mb.closed {
			mb.mu.Unlock()
			removeClose()
		} else {
			mb.removeClose = removeClose
			mb.mu.Unlock()
		}
	}
	close(mb.ready)
	return mb, nil
}

func (m *busMailbox) detach() {
	m.closeOnce.Do(func() {
		mailboxMu.Lock()
		if mailboxes[m.b] == m {
			delete(mailboxes, m.b)
		}
		mailboxMu.Unlock()

		m.mu.Lock()
		m.closed = true
		unsub := m.unsub
		removeClose := m.removeClose
		m.removeClose = nil
		close(m.notify)
		m.mu.Unlock()
		if removeClose != nil {
			removeClose()
		}
		if unsub != nil {
			unsub()
		}
	})
}

func (m *busMailbox) record(agentID string, entry MailboxEntry) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	list := append(m.byAgent[agentID], entry)
	if len(list) > maxMailboxEntries {
		copy(list, list[len(list)-maxMailboxEntries:])
		list = list[:maxMailboxEntries]
	}
	m.byAgent[agentID] = list
	if entry.Seq > m.maxSeq[agentID] {
		m.maxSeq[agentID] = entry.Seq
	}
	close(m.notify)
	m.notify = make(chan struct{})
	m.mu.Unlock()
}

func (m *busMailbox) waitSeq(ctx context.Context, agentID string, seq uint64) {
	if seq == 0 {
		return
	}
	var done <-chan struct{}
	if ctx != nil {
		done = ctx.Done()
	}
	var timer *time.Timer
	var timeout <-chan time.Time
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		m.mu.Lock()
		if m.closed || m.maxSeq[agentID] >= seq {
			m.mu.Unlock()
			return
		}
		ch := m.notify
		m.mu.Unlock()
		if timer == nil {
			timer = time.NewTimer(mailboxSyncTimeout)
			timeout = timer.C
		}
		select {
		case <-ch:
		case <-done:
			return
		case <-timeout:
			return
		}
	}
}

func (m *busMailbox) load(agentID, topic string, limit int) []MailboxEntry {
	m.mu.Lock()
	defer m.mu.Unlock()
	src := m.byAgent[agentID]
	if len(src) == 0 {
		return nil
	}
	var out []MailboxEntry
	for _, entry := range src {
		if topic != "" && entry.Message.Topic != topic {
			continue
		}
		out = append(out, entry)
	}
	if limit > 0 && len(out) > limit {
		out = out[len(out)-limit:]
	}
	cp := make([]MailboxEntry, len(out))
	copy(cp, out)
	return cp
}

func init() { resource.Register(agentResolver{}) }
