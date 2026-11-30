package bus

import "sync"

// Manager owns one Bus per tenant; events never cross tenant boundaries
// because they only exist inside their tenant's Bus instance. Subscribers
// attach to the Bus returned by Bus(tenantID) — the same instance an
// agent.Context must be constructed with.
type Manager struct {
	mu          sync.Mutex
	buses       map[string]*Bus
	newBus      func(tenantID string) *Bus
	closeTenant func(tenantID string)
	closeMgr    func() error
}

// NewManager creates an in-process multi-tenant bus manager.
func NewManager() *Manager {
	return &Manager{
		buses:  make(map[string]*Bus),
		newBus: func(string) *Bus { return New() },
	}
}

// Bus returns the tenant's Bus, creating it on first use. An empty
// tenantID is a programming error and panics.
func (m *Manager) Bus(tenantID string) *Bus {
	if tenantID == "" {
		panic("bus: Manager.Bus: empty tenantID")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.buses[tenantID]
	if !ok {
		b = m.newBus(tenantID)
		m.buses[tenantID] = b
	}
	return b
}

// CloseTenant closes and removes the tenant's Bus; a no-op when absent locally,
// while still forwarding tenant teardown when backed by a remote Bus server.
func (m *Manager) CloseTenant(tenantID string) {
	if tenantID == "" {
		return
	}
	m.mu.Lock()
	b, ok := m.buses[tenantID]
	delete(m.buses, tenantID)
	m.mu.Unlock()
	if ok {
		_ = b.Close()
	}
	if m.closeTenant != nil {
		m.closeTenant(tenantID)
	}
}

// Close closes every tenant Bus and empties the manager. Idempotent.
func (m *Manager) Close() error {
	m.mu.Lock()
	buses := m.buses
	m.buses = make(map[string]*Bus)
	closeMgr := m.closeMgr
	m.closeMgr = nil
	m.mu.Unlock()
	var firstErr error
	for _, b := range buses {
		if err := b.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if closeMgr != nil {
		if err := closeMgr(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
