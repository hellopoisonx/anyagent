package worker

import (
	"strings"

	"anyagent/pkg/ai"
	"anyagent/pkg/webproto"
)

func summaryOf(sess *session) webproto.SessionSummary {
	_, updatedAt, _, _ := sess.loop.Context().Stat()
	msgs := projectHistory(sess.loop.History())
	return webproto.SessionSummary{
		ID:           sess.loop.ID(),
		TenantID:     sess.tenant,
		Role:         sess.opts.Role,
		Adapter:      string(sess.opts.Adapter),
		Model:        sess.opts.Model,
		Workspace:    sess.opts.Workspace,
		ApprovalMode: webproto.ApprovalMode(sess.loop.Executor().ApprovalMode()),
		LastMessage:  lastMessagePreview(msgs),
		UpdatedAt:    updatedAt,
		Running:      sess.isRunning(),
	}
}

func projectHistory(inputs []ai.Input) []webproto.HistoryMessage {
	out := make([]webproto.HistoryMessage, 0)
	var current *webproto.HistoryMessage
	ensureAssistant := func() *webproto.HistoryMessage {
		if current == nil {
			out = append(out, webproto.HistoryMessage{Role: webproto.RoleAssistant})
			current = &out[len(out)-1]
		}
		return current
	}

	for _, in := range inputs {
		switch v := in.(type) {
		case ai.Message:
			switch v.Role {
			case ai.RoleUser:
				current = nil
				out = append(out, webproto.HistoryMessage{Role: webproto.RoleUser, Text: v.Content})
			case ai.RoleAssistant:
				msg := ensureAssistant()
				if msg.Text != "" && v.Content != "" {
					msg.Text += "\n\n" + v.Content
				} else if v.Content != "" {
					msg.Text = v.Content
				}
			case ai.RoleNotification:
				current = nil
				out = append(out, webproto.HistoryMessage{Role: webproto.RoleNotification, Text: v.Content})
			}
		case ai.Reasoning:
			text := v.Content
			if text == "" {
				text = v.Summary
			}
			if text == "" {
				continue
			}
			msg := ensureAssistant()
			if msg.Reasoning != "" {
				msg.Reasoning += "\n" + text
			} else {
				msg.Reasoning = text
			}
		case ai.ToolCall:
			msg := ensureAssistant()
			msg.Tools = append(msg.Tools, webproto.HistoryToolCall{
				CallID:    v.CallID,
				Name:      v.Name,
				Arguments: v.Arguments,
			})
		case ai.ToolResult:
			msg := ensureAssistant()
			matched := false
			for i := range msg.Tools {
				if v.CallID != "" && msg.Tools[i].CallID == v.CallID {
					msg.Tools[i].Output = v.Output
					msg.Tools[i].HasOutput = true
					matched = true
					break
				}
			}
			if !matched {
				msg.Tools = append(msg.Tools, webproto.HistoryToolCall{
					CallID:    v.CallID,
					Name:      "tool",
					Output:    v.Output,
					HasOutput: true,
				})
			}
		}
	}
	return out
}

func lastMessagePreview(msgs []webproto.HistoryMessage) string {
	for i := len(msgs) - 1; i >= 0; i-- {
		m := msgs[i]
		if text := strings.TrimSpace(m.Text); text != "" {
			return text
		}
		if len(m.Tools) > 0 {
			return "Used " + m.Tools[len(m.Tools)-1].Name
		}
	}
	return ""
}
