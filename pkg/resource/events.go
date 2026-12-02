package resource

import (
	"fmt"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
)

const (
	EventAgentMessage  bus.Type = "agent.message"
	EventTimeDelivered bus.Type = "time.delivered"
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

type TimeDelivered struct {
	ID        string    `json:"id"`
	Target    string    `json:"target,omitempty"`
	DeliverAt time.Time `json:"deliverAt"`
	Content   string    `json:"content"`
}

func (d TimeDelivered) Message() ai.Message {
	return ai.Message{
		Role:    ai.RoleNotification,
		Content: fmt.Sprintf("scheduled delivery arrived: %s\n%s", d.ID, d.Content),
	}
}
