// Package config provides per-tenant configuration backed by etcd.
//
// Each tenant's configuration is a single JSON document stored under one
// etcd key ("{Prefix}/{tenantID}"). Documents are read and monitored with
// viper's remote/etcd3 provider (polled, see watcher.go) and every load or
// change is published as an event on the tenant's bus (the same bus.Manager
// instance the application already uses, so agent and config events share
// one bus per tenant).
package config

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	_ "github.com/spf13/viper/remote" // registers the crypt/etcd3 factory into viper.RemoteConfig
	"go.uber.org/zap"

	crypt "github.com/sagikazarmark/crypt/config"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
)

// DefaultPrefix is the etcd key prefix used when Options.Prefix is empty.
const DefaultPrefix = "/anyagent/config"

// DefaultInterval is the poll interval used when Options.Interval is <= 0.
const DefaultInterval = 5 * time.Second

// Options configures a Manager.
type Options struct {
	// Endpoints are the etcd client endpoints; required. Multiple endpoints
	// are joined with ";" for the viper remote provider.
	Endpoints []string
	// Prefix is the etcd key prefix; default DefaultPrefix. A leading "/"
	// is ensured, a trailing "/" is trimmed.
	Prefix string
	// Interval is the watcher poll interval; default DefaultInterval.
	Interval time.Duration
	// Logger receives watcher diagnostics; default logs.L().
	Logger *zap.Logger
}

// Manager owns one Tenant (etcd key + watcher + bus) per tenantID and the
// write API for tenant documents. Create with NewManager; safe for
// concurrent use.
type Manager struct {
	endpoints []string
	prefix    string
	interval  time.Duration
	log       *zap.Logger
	buses     *bus.Manager
	cm        crypt.ConfigManager

	mu      sync.Mutex
	closed  bool
	tenants map[string]*Tenant
}

// NewManager validates opts and builds the etcd-backed config manager. The
// underlying etcd client is lazy (created by crypt, shared per endpoint set
// with viper remote reads), so no I/O happens here. Bind a bus manager with
// AttachManager before using Tenant or automatic per-tenant watchers.
func NewManager(opts Options) (*Manager, error) {
	if len(opts.Endpoints) == 0 {
		return nil, fmt.Errorf("config: no etcd endpoints")
	}
	interval := opts.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	log := opts.Logger
	if log == nil {
		log = logs.L()
	}
	cm, err := crypt.NewStandardEtcdV3ConfigManager(opts.Endpoints)
	if err != nil {
		return nil, fmt.Errorf("config: creating etcd config manager: %w", err)
	}
	return &Manager{
		endpoints: opts.Endpoints,
		prefix:    normalizePrefix(opts.Prefix),
		interval:  interval,
		log:       log,
		cm:        cm,
		tenants:   make(map[string]*Tenant),
	}, nil
}

func normalizePrefix(p string) string {
	if p == "" {
		return DefaultPrefix
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return strings.TrimSuffix(p, "/")
}

// key returns the full etcd key for a tenant, e.g. "/anyagent/config/t1".
func (m *Manager) key(tenantID string) string {
	return m.prefix + "/" + tenantID
}

// AttachManager binds m to buses so every tenant bus receives a config watcher
// attached directly to that bus and tenant teardown stops its watcher.
func (m *Manager) AttachManager(buses *bus.Manager) {
	if buses == nil {
		return
	}
	m.mu.Lock()
	if m.closed || m.buses == buses {
		m.mu.Unlock()
		return
	}
	m.buses = buses
	m.mu.Unlock()

	buses.OnTenant(func(tenantID string, b *bus.Bus) {
		if _, err := m.AttachTenant(tenantID, b); err != nil {
			m.log.Warn("config: attach tenant failed", zap.String("tenant", tenantID), zap.Error(err))
		}
	})
	buses.OnCloseTenant(m.CloseTenant)
}

// AttachTenant binds a config watcher for tenantID directly to b without
// calling m.buses.Bus(tenantID), making it safe inside bus.Manager.OnTenant
// hooks. Validates tenantID with bus.ValidateTenantID and returns ErrClosed
// when m is closed.
func (m *Manager) AttachTenant(tenantID string, b *bus.Bus) (*Tenant, error) {
	if err := bus.ValidateTenantID(tenantID); err != nil {
		return nil, fmt.Errorf("config: AttachTenant: %w", err)
	}
	if b == nil {
		return nil, fmt.Errorf("config: AttachTenant: nil bus")
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, ErrClosed
	}
	var prev *Tenant
	if existing, ok := m.tenants[tenantID]; ok {
		if existing.bus == b {
			m.mu.Unlock()
			return existing, nil
		}
		prev = existing
	}
	t := newTenant(tenantID, m.key(tenantID), b, m.endpoints, m.interval, m.log)
	m.tenants[tenantID] = t
	m.mu.Unlock()
	if prev != nil {
		prev.stop()
	}
	go t.watch()
	return t, nil
}

// Tenant returns the tenant's config handle, creating and starting its
// watcher on first use (mirrors bus.Manager.Bus). Returns nil if m is closed,
// not attached to a bus.Manager, or tenantID fails bus.ValidateTenantID.
func (m *Manager) Tenant(tenantID string) *Tenant {
	if err := bus.ValidateTenantID(tenantID); err != nil {
		m.log.Warn("config: ignoring invalid tenantID", zap.String("tenant", tenantID), zap.Error(err))
		return nil
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil
	}
	if t, ok := m.tenants[tenantID]; ok {
		m.mu.Unlock()
		return t
	}
	buses := m.buses
	m.mu.Unlock()
	if buses == nil {
		return nil
	}
	t, err := m.AttachTenant(tenantID, buses.Bus(tenantID))
	if err != nil {
		return nil
	}
	return t
}

// Put writes the whole tenant document to etcd. The watcher picks the
// change up within one Interval. Errors: invalid tenantID (per
// bus.ValidateTenantID), closed manager, doc not a JSON object, or etcd failure.
func (m *Manager) Put(tenantID string, doc []byte) error {
	if err := bus.ValidateTenantID(tenantID); err != nil {
		return fmt.Errorf("config: Put: invalid tenantID %q: %w", tenantID, err)
	}
	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return ErrClosed
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(doc, &obj); err != nil || obj == nil {
		return fmt.Errorf("config: Put: doc must be a JSON object")
	}
	if err := m.cm.Set(m.key(tenantID), doc); err != nil {
		return fmt.Errorf("config: Put: etcd: %w", err)
	}
	return nil
}

// CloseTenant stops the tenant's watcher and drops the handle. It never
// closes the tenant bus (bus lifetime is owned by the application). No-op
// when the tenant has no watcher.
func (m *Manager) CloseTenant(tenantID string) {
	m.mu.Lock()
	t, ok := m.tenants[tenantID]
	delete(m.tenants, tenantID)
	m.mu.Unlock()
	if ok {
		t.stop()
	}
}

// Close stops every watcher and prevents new watchers from being created. Idempotent.
func (m *Manager) Close() error {
	m.mu.Lock()
	m.closed = true
	tenants := m.tenants
	m.tenants = make(map[string]*Tenant)
	m.mu.Unlock()
	for _, t := range tenants {
		t.stop()
	}
	return nil
}

// Tenant is one tenant's configuration: a snapshot of the JSON document
// stored at its etcd key, kept fresh by a polling watcher that publishes
// config.loaded / config.changed events on the tenant's bus.
type Tenant struct {
	id        string
	key       string
	bus       *bus.Bus
	endpoints []string
	interval  time.Duration
	log       *zap.Logger

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{} // closed when the watch loop has exited

	mu       sync.Mutex
	cur      map[string]any // current snapshot; immutable after swap
	curRaw   []byte         // canonical JSON of cur, for change detection
	loaded   bool
	loadedCh chan struct{} // closed once the first successful read happened
}

func newTenant(id, key string, b *bus.Bus, endpoints []string, interval time.Duration, log *zap.Logger) *Tenant {
	ctx, cancel := context.WithCancel(context.Background())
	return &Tenant{
		id:        id,
		key:       key,
		bus:       b,
		endpoints: endpoints,
		interval:  interval,
		log:       log,
		ctx:       ctx,
		cancel:    cancel,
		done:      make(chan struct{}),
		loadedCh:  make(chan struct{}),
	}
}

// ID returns the tenantID.
func (t *Tenant) ID() string { return t.id }

// Get returns the value for key (case-insensitive; viper lowercases keys)
// or nil when absent or before the first successful load.
func (t *Tenant) Get(key string) any {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.loaded {
		return nil
	}
	return t.cur[strings.ToLower(key)]
}

// All returns the current snapshot, or nil before the first successful
// load. The returned map is never mutated after the swap; treat it as
// read-only.
func (t *Tenant) All() map[string]any {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.loaded {
		return nil
	}
	return t.cur
}

// Unmarshal decodes the current document into v. Returns ErrNotLoaded
// before the first successful load.
func (t *Tenant) Unmarshal(v any) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.loaded {
		return ErrNotLoaded
	}
	return json.Unmarshal(t.curRaw, v)
}

// WaitLoaded blocks until the first successful read of the tenant document,
// then returns nil; returns ErrClosed if the watcher stops before loading, or
// ctx.Err() if ctx is done first.
func (t *Tenant) WaitLoaded(ctx context.Context) error {
	select {
	case <-t.loadedCh:
		return nil
	default:
	}
	select {
	case <-t.loadedCh:
		return nil
	case <-t.done:
		select {
		case <-t.loadedCh:
			return nil
		default:
			return ErrClosed
		}
	case <-ctx.Done():
		return ctx.Err()
	}
}

// stop cancels the watcher and waits for its loop to exit.
func (t *Tenant) stop() {
	t.cancel()
	<-t.done
}
