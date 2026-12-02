package bus

import (
	"slices"
	"sync"
)

// TenantHook is invoked synchronously when a tenant's Bus is first created,
// before Bus(tenantID) returns to callers. Hooks must use b directly and must
// not re-entrantly call m.Bus(tenantID).
type TenantHook func(tenantID string, b *Bus)

// Manager owns one Bus per tenant; events never cross tenant boundaries
// because they only exist inside their tenant's Bus instance. Subscribers
// attach to the Bus returned by Bus(tenantID) — the same instance an
// agent.Context must be constructed with.
type Manager struct {
	mu               sync.Mutex
	closed           bool
	closedBus        *Bus
	buses            map[string]*Bus
	initWait         map[string]chan struct{}
	closing          map[string]chan struct{}
	newBus           func(tenantID string) *Bus
	tenantHooks      []TenantHook
	closeTenant      func(tenantID string)
	closeTenantHooks []func(tenantID string)
	closeMgr         func() error
}

func (m *Manager) Closed() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closed
}

func newManager(newBus func(tenantID string) *Bus, closeTenant func(string), closeMgr func() error) *Manager {
	return &Manager{
		buses:       make(map[string]*Bus),
		initWait:    make(map[string]chan struct{}),
		closing:     make(map[string]chan struct{}),
		newBus:      newBus,
		closeTenant: closeTenant,
		closeMgr:    closeMgr,
	}
}

func NewManager() *Manager {
	return newManager(func(tenantID string) *Bus { return &Bus{t: newDispatcher(tenantID)} }, nil, nil)
}

// OnTenant registers fn to run whenever a tenant Bus is created on m (and
// immediately for any tenant Buses already active). Tenants currently running
// initialization hooks pick up fn before Bus(tenantID) returns. A nil fn or a
// call on a closed Manager is a no-op.
func (m *Manager) OnTenant(fn TenantHook) {
	if fn == nil {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.tenantHooks = append(m.tenantHooks, fn)
	existing := make(map[string]*Bus, len(m.buses))
	for tid, b := range m.buses {
		if _, initializing := m.initWait[tid]; !initializing {
			existing[tid] = b
		}
	}
	m.mu.Unlock()
	for tid, b := range existing {
		fn(tid, b)
	}
}

// OnCloseTenant registers fn to run whenever a tenant is closed via
// CloseTenant or Manager.Close.
func (m *Manager) OnCloseTenant(fn func(tenantID string)) {
	if fn == nil {
		return
	}
	m.mu.Lock()
	m.closeTenantHooks = append(m.closeTenantHooks, fn)
	m.mu.Unlock()
}

func (m *Manager) Tenants() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.buses))
	for tid := range m.buses {
		out = append(out, tid)
	}
	return out
}

// Bus returns the tenant's Bus, creating it on first use. An empty
// tenantID is a programming error and panics.
func (m *Manager) Bus(tenantID string) *Bus {
	if tenantID == "" {
		panic("bus: Manager.Bus: empty tenantID")
	}
	for {
		m.mu.Lock()
		if m.closed {
			if m.closedBus == nil {
				b := New()
				_ = b.Close()
				m.closedBus = b
			}
			b := m.closedBus
			m.mu.Unlock()
			return b
		}
		if wait := m.closing[tenantID]; wait != nil {
			m.mu.Unlock()
			<-wait
			continue
		}
		if b, ok := m.buses[tenantID]; ok {
			wait := m.initWait[tenantID]
			m.mu.Unlock()
			if wait != nil {
				<-wait
			}
			return b
		}
		b := m.newBus(tenantID)
		m.buses[tenantID] = b
		if len(m.tenantHooks) == 0 {
			m.mu.Unlock()
			return b
		}
		if m.initWait == nil {
			m.initWait = make(map[string]chan struct{})
		}
		wait := make(chan struct{})
		m.initWait[tenantID] = wait
		batch := slices.Clone(m.tenantHooks)
		ran := len(batch)
		m.mu.Unlock()

		for {
			for _, h := range batch {
				h(tenantID, b)
			}
			m.mu.Lock()
			if m.closed || m.buses[tenantID] != b || ran >= len(m.tenantHooks) {
				if m.initWait[tenantID] == wait {
					delete(m.initWait, tenantID)
				}
				m.mu.Unlock()
				close(wait)
				return b
			}
			batch = slices.Clone(m.tenantHooks[ran:])
			ran = len(m.tenantHooks)
			m.mu.Unlock()
		}
	}
}

// CloseTenant closes and removes the tenant's Bus; a no-op when absent locally,
// while still forwarding tenant teardown when backed by a remote Bus server.
// Concurrent Bus(tenantID) calls wait until teardown finishes before recreating.
func (m *Manager) CloseTenant(tenantID string) {
	if tenantID == "" {
		return
	}
	for {
		m.mu.Lock()
		if wait := m.closing[tenantID]; wait != nil {
			m.mu.Unlock()
			<-wait
			continue
		}
		b, ok := m.buses[tenantID]
		wait := m.initWait[tenantID]
		delete(m.buses, tenantID)
		closeFn := m.closeTenant
		if !ok && closeFn == nil {
			m.mu.Unlock()
			return
		}
		var hooks []func(tenantID string)
		if ok {
			hooks = slices.Clone(m.closeTenantHooks)
		}
		if m.closing == nil {
			m.closing = make(map[string]chan struct{})
		}
		closingDone := make(chan struct{})
		m.closing[tenantID] = closingDone
		m.mu.Unlock()

		if wait != nil {
			<-wait
		}
		if ok {
			for _, fn := range hooks {
				fn(tenantID)
			}
			_ = b.Close()
		}
		if closeFn != nil {
			closeFn(tenantID)
		}

		m.mu.Lock()
		if m.closing[tenantID] == closingDone {
			delete(m.closing, tenantID)
		}
		m.mu.Unlock()
		close(closingDone)
		return
	}
}

// Close closes every tenant Bus and empties the manager. Idempotent.
func (m *Manager) Close() error {
	m.mu.Lock()
	m.closed = true
	buses := m.buses
	m.buses = make(map[string]*Bus)
	waits := make([]chan struct{}, 0, len(m.initWait))
	for _, w := range m.initWait {
		waits = append(waits, w)
	}
	hooks := slices.Clone(m.closeTenantHooks)
	closeMgr := m.closeMgr
	m.closeMgr = nil
	m.mu.Unlock()
	for _, w := range waits {
		<-w
	}
	for tid := range buses {
		for _, fn := range hooks {
			fn(tid)
		}
	}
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
