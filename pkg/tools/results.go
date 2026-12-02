package tools

import (
	"context"
	"fmt"
	"sync"
	"time"
	"unicode/utf8"

	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
)

const (
	OutputViewLimit = 8192
	OutputHeadBytes = 400
)

const maxStoredOutputs = 512

// ManifestStatus is the lifecycle state of a stored tool manifest.
type ManifestStatus string

const (
	ManifestRunning   ManifestStatus = "running"
	ManifestCompleted ManifestStatus = "completed"
	ManifestFailed    ManifestStatus = "failed"
)

type Manifest struct {
	ID           string         `json:"id"`
	TenantID     string         `json:"tenantID,omitempty"`
	AgentID      string         `json:"agentID,omitempty"`
	CallID       string         `json:"callID,omitempty"`
	InvocationID string         `json:"invocationID,omitempty"`
	Tool         string         `json:"tool,omitempty"`
	Status       ManifestStatus `json:"status"`
	TotalBytes   int            `json:"totalBytes"`
	Truncated    bool           `json:"truncated"`
	Output       string         `json:"output,omitempty"`
	UpdatedAt    time.Time      `json:"updatedAt"`
}

type manifestBucket struct {
	items map[string]Manifest
	order []string
}

// ManifestStore holds bounded per-agent tool output manifests scoped to a
// single tenant bus. Safe for concurrent use.
type ManifestStore struct {
	mu     sync.Mutex
	agents map[string]*manifestBucket
}

// NewManifestStore creates an empty bus-scoped ManifestStore.
func NewManifestStore() *ManifestStore {
	return &ManifestStore{agents: map[string]*manifestBucket{}}
}

// Store records m under agentID, evicting the oldest entries within that
// agent's bucket when it exceeds maxStoredOutputs. Reports whether m was stored.
func (s *ManifestStore) Store(agentID string, m Manifest) bool {
	if s == nil || agentID == "" || m.ID == "" {
		return false
	}
	m.AgentID = agentID
	if m.UpdatedAt.IsZero() {
		m.UpdatedAt = time.Now().UTC()
	}
	if m.TotalBytes == 0 && m.Output != "" {
		m.TotalBytes = len(m.Output)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.agents[agentID]
	if b == nil {
		b = &manifestBucket{items: map[string]Manifest{}}
		s.agents[agentID] = b
	}
	if _, dup := b.items[m.ID]; !dup {
		b.order = append(b.order, m.ID)
		for len(b.order) > maxStoredOutputs {
			delete(b.items, b.order[0])
			b.order = b.order[1:]
		}
	}
	b.items[m.ID] = m
	return true
}

// Load returns the manifest id stored for agentID.
func (s *ManifestStore) Load(agentID, id string) (Manifest, bool) {
	if s == nil || agentID == "" || id == "" {
		return Manifest{}, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	b := s.agents[agentID]
	if b == nil {
		return Manifest{}, false
	}
	m, ok := b.items[id]
	return m, ok
}

// DeleteAgent removes all manifests stored for agentID.
func (s *ManifestStore) DeleteAgent(agentID string) {
	if s == nil || agentID == "" {
		return
	}
	s.mu.Lock()
	delete(s.agents, agentID)
	s.mu.Unlock()
}

var (
	manifestStoresMu sync.Mutex
	manifestStores   = map[*bus.Bus]*ManifestStore{}
)

func ensureManifestStore(b *bus.Bus) *ManifestStore {
	if b == nil {
		return nil
	}
	manifestStoresMu.Lock()
	s := manifestStores[b]
	created := false
	if s == nil {
		s = NewManifestStore()
		manifestStores[b] = s
		created = true
	}
	manifestStoresMu.Unlock()
	if created {
		b.OnClose(func() {
			manifestStoresMu.Lock()
			if manifestStores[b] == s {
				delete(manifestStores, b)
			}
			manifestStoresMu.Unlock()
		})
	}
	return s
}

// StoreManifestContext stores m in the manifest store scoped to ctx's bus and
// agentID. Calls lacking a bus or agentID in ctx are ignored.
func StoreManifestContext(ctx context.Context, m Manifest) {
	if m.ID == "" {
		return
	}
	b, ok := resource.BusFrom(ctx)
	if !ok {
		return
	}
	if m.AgentID == "" {
		m.AgentID = resource.AgentIDFrom(ctx)
	}
	if m.AgentID == "" {
		return
	}
	if m.TenantID == "" {
		m.TenantID = resource.TenantIDFrom(ctx)
	}
	ensureManifestStore(b).Store(m.AgentID, m)
}

// LoadManifestContext resolves id within ctx's (bus, agentID) manifest scope.
func LoadManifestContext(ctx context.Context, id string) (Manifest, bool) {
	if id == "" {
		return Manifest{}, false
	}
	b, ok := resource.BusFrom(ctx)
	if !ok {
		return Manifest{}, false
	}
	agentID := resource.AgentIDFrom(ctx)
	if agentID == "" {
		return Manifest{}, false
	}
	manifestStoresMu.Lock()
	s := manifestStores[b]
	manifestStoresMu.Unlock()
	if s == nil {
		return Manifest{}, false
	}
	return s.Load(agentID, id)
}

// DeleteSessionManifests discards all stored manifests for agentID on bus b.
func DeleteSessionManifests(b *bus.Bus, agentID string) {
	if b == nil || agentID == "" {
		return
	}
	manifestStoresMu.Lock()
	s := manifestStores[b]
	manifestStoresMu.Unlock()
	if s != nil {
		s.DeleteAgent(agentID)
	}
}

// truncateOutput shapes one tool output for the model: outputs within the
// view limit pass through unchanged; larger ones are stored in full under the
// caller's (bus, agentID) scope and replaced by the truncation stub.
func truncateOutput(ctx context.Context, callID, toolName, out string) string {
	if len(out) <= OutputViewLimit {
		return out
	}
	StoreManifestContext(ctx, Manifest{
		ID:         callID,
		CallID:     callID,
		Tool:       toolName,
		Status:     ManifestCompleted,
		TotalBytes: len(out),
		Truncated:  true,
		Output:     out,
	})
	return fmt.Sprintf(
		"[tool_result truncated (%s): %d bytes exceed the %d-byte view limit. First %d bytes:\n%s\n… call expand_tool_result with call_id \"%s\" (and optional offset/limit) to read the full output in pages.]",
		toolName, len(out), OutputViewLimit, OutputHeadBytes, outputHead(out), callID,
	)
}

// outputHead cuts the stub preview at OutputHeadBytes without splitting a
// trailing UTF-8 rune.
func outputHead(out string) string {
	n := OutputHeadBytes
	if n > len(out) {
		n = len(out)
	}
	for n < len(out) && !utf8.RuneStart(out[n]) {
		n++
	}
	return out[:n]
}
