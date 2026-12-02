package worker

import (
	"errors"
	"io"
	"sync"

	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
)

// Manager tracks tenant worker Services attached to a bus.Manager and tears
// them down on tenant close or Manager.Close.
type Manager struct {
	opts []Option

	mu       sync.Mutex
	closed   bool
	services map[string]*Service
}

var _ io.Closer = (*Manager)(nil)

// AttachManager wires worker Services onto mgr for every active and future
// tenant and tears them down automatically when tenants or mgr close.
func AttachManager(mgr *bus.Manager, opts ...Option) *Manager {
	if mgr == nil {
		panic("worker: AttachManager: nil bus.Manager")
	}
	m := &Manager{
		opts:     append([]Option(nil), opts...),
		services: make(map[string]*Service),
	}
	mgr.OnTenant(func(tenantID string, b *bus.Bus) {
		if _, err := m.AttachTenant(tenantID, b); err != nil && !errors.Is(err, bus.ErrClosed) {
			logs.Error("worker: attach tenant failed",
				zap.String("tenant", tenantID), zap.Error(err))
		}
	})
	mgr.OnCloseTenant(m.CloseTenant)
	return m
}

// AttachTenant attaches and tracks a worker Service for tenantID on b.
func (m *Manager) AttachTenant(tenantID string, b *bus.Bus, opts ...Option) (*Service, error) {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, bus.ErrClosed
	}
	if prev, ok := m.services[tenantID]; ok && prev.bus == b && !prev.isClosed() {
		m.mu.Unlock()
		return prev, nil
	}
	merged := m.opts
	if len(opts) > 0 {
		merged = make([]Option, 0, len(m.opts)+len(opts))
		merged = append(merged, m.opts...)
		merged = append(merged, opts...)
	}
	m.mu.Unlock()

	svc, err := AttachTenant(tenantID, b, merged...)
	if err != nil {
		return nil, err
	}

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		_ = svc.Close()
		return nil, bus.ErrClosed
	}
	prev := m.services[tenantID]
	m.services[tenantID] = svc
	m.mu.Unlock()

	if prev != nil && prev != svc {
		_ = prev.Close()
	}
	return svc, nil
}

// CloseTenant detaches and closes the worker Service tracked for tenantID.
func (m *Manager) CloseTenant(tenantID string) {
	m.mu.Lock()
	svc := m.services[tenantID]
	delete(m.services, tenantID)
	m.mu.Unlock()
	if svc != nil {
		_ = svc.Close()
	}
}

// Close stops every tracked tenant Service. Idempotent.
func (m *Manager) Close() error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	m.closed = true
	svcs := make([]*Service, 0, len(m.services))
	for _, svc := range m.services {
		svcs = append(svcs, svc)
	}
	m.services = make(map[string]*Service)
	m.mu.Unlock()

	var firstErr error
	for _, svc := range svcs {
		if err := svc.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
