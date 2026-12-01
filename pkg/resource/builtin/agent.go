package builtin

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
)

const (
	TypeAgent                  = "agent"
	EventAgentMessage bus.Type = "agent.message"
	maxMailboxEntries          = 256
)

type AgentMessage struct {
	From    string    `json:"from,omitempty"`
	To      string    `json:"to"`
	Topic   string    `json:"topic,omitempty"`
	Content string    `json:"content"`
	SentAt  time.Time `json:"sentAt,omitempty"`
}

func (m AgentMessage) Message() ai.Message {
	head := "agent message"
	if m.From != "" {
		head += " from " + m.From
	}
	if m.Topic != "" {
		head += " (" + m.Topic + ")"
	}
	return ai.Message{
		Role:    ai.RoleNotification,
		Content: head + "\n" + m.Content,
	}
}

type MailboxEntry struct {
	Seq     uint64       `json:"seq"`
	Message AgentMessage `json:"message"`
}

var (
	mailboxMu sync.RWMutex
	mailboxes = map[*bus.Bus]map[string][]MailboxEntry{}
)

type agentResolver struct{}

func (agentResolver) Type() string { return TypeAgent }

func (agentResolver) Resolve(ctx context.Context, link resource.Link) (resource.Result, error) {
	b, ok := bus.FromContext(ctx)
	if !ok {
		return resource.Result{}, fmt.Errorf("%w: agent link requires bus in context", resource.ErrUnavailable)
	}
	targetID, topic, err := parseAgentPath(link)
	if err != nil {
		return resource.Result{}, err
	}
	limit, _, err := parseNonNegInt(link.Query.Get("limit"))
	if err != nil {
		return resource.Result{}, fmt.Errorf("%w: limit: %v", resource.ErrInvalidLink, err)
	}

	entries := loadMailbox(b, targetID, topic, limit)
	var lines []string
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
	return resource.Result{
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

func (agentResolver) Write(ctx context.Context, link resource.Link, content string) (resource.Result, error) {
	b, ok := bus.FromContext(ctx)
	if !ok {
		return resource.Result{}, fmt.Errorf("%w: agent link requires bus in context", resource.ErrUnavailable)
	}
	targetID, topic, err := parseAgentPath(link)
	if err != nil {
		return resource.Result{}, err
	}
	msg := AgentMessage{
		From:    resource.AgentIDFrom(ctx),
		To:      targetID,
		Topic:   topic,
		Content: content,
		SentAt:  time.Now().UTC(),
	}
	seq, err := bus.Publish(b, ctx, EventAgentMessage, targetID, msg)
	if err != nil {
		return resource.Result{}, err
	}
	appendMailbox(b, targetID, MailboxEntry{Seq: seq, Message: msg})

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
	res, err := r.Resolve(ctx, link)
	if err != nil {
		return resource.Result{}, err
	}
	if count, _ := res.Meta["count"].(int); count == 0 {
		return formatGrepResult(link, nil, false, res.Meta), nil
	}
	var matches []string
	capped := false
	if err := scanGrepLines(link.String(), []byte(res.Content), re, &matches, &capped); err != nil && !errors.Is(err, fs.SkipAll) {
		return resource.Result{}, fmt.Errorf("agent %s: %w", link.Path, err)
	}
	return formatGrepResult(link, matches, capped, res.Meta), nil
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

func appendMailbox(b *bus.Bus, agentID string, entry MailboxEntry) {
	mailboxMu.Lock()
	byAgent := mailboxes[b]
	created := false
	if byAgent == nil {
		byAgent = map[string][]MailboxEntry{}
		mailboxes[b] = byAgent
		created = true
	}
	list := append(byAgent[agentID], entry)
	if len(list) > maxMailboxEntries {
		list = list[len(list)-maxMailboxEntries:]
	}
	byAgent[agentID] = list
	mailboxMu.Unlock()
	if created {
		b.OnClose(func() {
			mailboxMu.Lock()
			delete(mailboxes, b)
			mailboxMu.Unlock()
		})
	}
}

func loadMailbox(b *bus.Bus, agentID, topic string, limit int) []MailboxEntry {
	mailboxMu.RLock()
	defer mailboxMu.RUnlock()
	src := mailboxes[b][agentID]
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
