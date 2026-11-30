package bus

import (
	"slices"
	"sync"
)

// Manager owns one Bus per tenant; events never cross tenant boundaries
// because they only exist inside their tenant's Bus instance. Subscribers
// attach to the Bus returned by Bus(tenantID) — the same instance an
// agent.Context must be constructed with.
// TenantHook is invoked synchronously when a tenant's Bus is first created,
// before Bus(tenantID) returns to callers.
type TenantHook func(tenantID string, b *Bus)

var (
	defaultHookMu     sync.RWMutex
	defaultTenantHook TenantHook
)

// SetDefaultTenantHook installs a process-wide fallback TenantHook used by
// Managers that have not configured explicit tenant hooks via OnTenant.
func SetDefaultTenantHook(fn TenantHook) {
	defaultHookMu.Lock()
	defaultTenantHook = fn
	defaultHookMu.Unlock()
}

func getDefaultTenantHook() TenantHook {
	defaultHookMu.RLock()
	defer defaultHookMu.RUnlock()
	return defaultTenantHook
}

// Manager owns one Bus per tenant; events never cross tenant boundaries
// because they only exist inside their tenant's Bus instance. Subscribers
// attach to the Bus returned by Bus(tenantID) — the same instance an
// agent.Context must be constructed with.
type Manager struct {
	mu               sync.Mutex
	buses            map[string]*Bus
	initWait         map[string]chan struct{}
	newBus           func(tenantID string) *Bus
	tenantHooks      []TenantHook
	hooksConfigured  bool
	closeTenant      func(tenantID string)
	closeTenantHooks []func(tenantID string)
	closeMgr         func() error
}

// NewManager creates an in-process multi-tenant bus manager.
func NewManager() *Manager {
	return &Manager{
		buses:    make(map[string]*Bus),
		initWait: make(map[string]chan struct{}),
		newBus:   func(string) *Bus { return New() },
	}
}

// OnTenant registers fn to run whenever a tenant Bus is created on m (and
// immediately for any tenant Buses already active). Calling OnTenant disables
// the fallback SetDefaultTenantHook for m; pass nil to disable fallback hooks
// without adding a local hook (e.g. pure remote proxy mode).
func (m *Manager) OnTenant(fn TenantHook) {
	m.mu.Lock()
	m.hooksConfigured = true
	var existing map[string]*Bus
	if fn != nil {
		m.tenantHooks = append(m.tenantHooks, fn)
		existing = make(map[string]*Bus, len(m.buses))
		for tid, b := range m.buses {
			if _, initializing := m.initWait[tid]; !initializing {
				existing[tid] = b
			}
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

// Tenants returns a snapshot of currently active tenant IDs.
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
	m.mu.Lock()
	if b, ok := m.buses[tenantID]; ok {
		wait := m.initWait[tenantID]
		m.mu.Unlock()
		if wait != nil {
			<-wait
		}
		return b
	}
	b := m.newBus(tenantID)
	if m.initWait == nil {
		m.initWait = make(map[string]chan struct{})
	}
	wait := make(chan struct{})
	m.buses[tenantID] = b
	m.initWait[tenantID] = wait
	hooks := append([]TenantHook(nil), m.tenantHooks...)
	configured := m.hooksConfigured
	m.mu.Unlock()

	if !configured {
		if def := getDefaultTenantHook(); def != nil {
			def(tenantID, b)
		}
	}
	for _, h := range hooks {
		h(tenantID, b)
	}

	m.mu.Lock()
	delete(m.initWait, tenantID)
	m.mu.Unlock()
	close(wait)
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
	wait := m.initWait[tenantID]
	delete(m.buses, tenantID)
	closeFn := m.closeTenant
	hooks := slices.Clone(m.closeTenantHooks)
	m.mu.Unlock()
	if wait != nil {
		<-wait
	}
	for _, fn := range hooks {
		fn(tenantID)
	}
	if ok {
		_ = b.Close()
	}
	if closeFn != nil {
		closeFn(tenantID)
	}
}

// Close closes every tenant Bus and empties the manager. Idempotent.
func (m *Manager) Close() error {
	m.mu.Lock()
	buses := m.buses
	m.buses = make(map[string]*Bus)
	hooks := slices.Clone(m.closeTenantHooks)
	closeMgr := m.closeMgr
	m.closeMgr = nil
	m.mu.Unlock()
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
