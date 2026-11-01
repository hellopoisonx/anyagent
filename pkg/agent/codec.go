package agent

import (
	"encoding/json"
	"time"

	"anyagent/pkg/ai"
)

// ai.Input is a sealed interface (Message, ToolCall, ToolResult, Reasoning);
// encoding/json cannot round-trip interface values directly, so history
// items use the kind-tagged envelope codec from pkg/ai.

// persistState mirrors Context's persistent fields one-to-one; the mutex
// and the tenant bus never serialize.
type persistState struct {
	ID        string                     `json:"ID"`
	TenantID  string                     `json:"TenantID"`
	TraceID   string                     `json:"TraceID"`
	CreatedAt time.Time                  `json:"CreatedAt"`
	UpdatedAt time.Time                  `json:"UpdatedAt"`
	Model     persistModel               `json:"Model"`
	Budget    TokenBudget                `json:"Budget"`
	Ext       map[string]json.RawMessage `json:"ext"`
	Audit     []AuditEntry               `json:"audit"`
}

type persistModel struct {
	Adapter      string         `json:"Adapter"`
	Model        string         `json:"Model"`
	Instructions string         `json:"Instructions"`
	History      []ai.InputJSON `json:"History"`
}

// MarshalJSON serializes the persistent fields under the context lock.
func (c *Context) MarshalJSON() ([]byte, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	history, err := ai.EncodeInputs(c.Model.History)
	if err != nil {
		return nil, err
	}
	return json.Marshal(persistState{
		ID:        c.ID,
		TenantID:  c.TenantID,
		TraceID:   c.TraceID,
		CreatedAt: c.CreatedAt,
		UpdatedAt: c.UpdatedAt,
		Model: persistModel{
			Adapter:      c.Model.Adapter,
			Model:        c.Model.Model,
			Instructions: c.Model.Instructions,
			History:      history,
		},
		Budget: c.Budget,
		Ext:    c.ext,
		Audit:  c.audit,
	})
}

// UnmarshalJSON restores the persistent fields under the context lock;
// a nil ext map is initialized empty.
func (c *Context) UnmarshalJSON(data []byte) error {
	var p persistState
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	history, err := ai.DecodeInputs(p.Model.History)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ID = p.ID
	c.TenantID = p.TenantID
	c.TraceID = p.TraceID
	c.CreatedAt = p.CreatedAt
	c.UpdatedAt = p.UpdatedAt
	c.Model = ModelState{
		Adapter:      p.Model.Adapter,
		Model:        p.Model.Model,
		Instructions: p.Model.Instructions,
		History:      history,
	}
	c.Budget = p.Budget
	c.ext = p.Ext
	if c.ext == nil {
		c.ext = make(map[string]json.RawMessage)
	}
	c.audit = p.Audit
	return nil
}
