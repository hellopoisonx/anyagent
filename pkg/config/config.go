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
	tenants map[string]*Tenant
}

// NewManager validates opts and builds the etcd-backed config manager. The
// underlying etcd client is lazy (created by crypt, shared per endpoint set
// with viper remote reads), so no I/O happens here.
func NewManager(opts Options, buses *bus.Manager) (*Manager, error) {
	if len(opts.Endpoints) == 0 {
		return nil, fmt.Errorf("config: no etcd endpoints")
	}
	if buses == nil {
		return nil, fmt.Errorf("config: nil bus manager")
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
		buses:     buses,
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

// Tenant returns the tenant's config handle, creating and starting its
// watcher on first use (mirrors bus.Manager.Bus). An empty tenantID or one
// containing "/" is a programming error and panics ("/" would escape the
// tenant key namespace).
func (m *Manager) Tenant(tenantID string) *Tenant {
	if tenantID == "" {
		panic("config: Manager.Tenant: empty tenantID")
	}
	if strings.Contains(tenantID, "/") {
		panic(fmt.Sprintf("config: Manager.Tenant: tenantID %q contains %q", tenantID, "/"))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	t, ok := m.tenants[tenantID]
	if !ok {
		t = newTenant(tenantID, m.key(tenantID), m.buses.Bus(tenantID), m.endpoints, m.interval, m.log)
		m.tenants[tenantID] = t
		go t.watch()
	}
	return t
}

// Put writes the whole tenant document to etcd. The watcher picks the
// change up within one Interval. Errors: invalid tenantID ("" or contains
// "/"), doc not a JSON object, or the etcd put failure.
func (m *Manager) Put(tenantID string, doc []byte) error {
	if tenantID == "" || strings.Contains(tenantID, "/") {
		return fmt.Errorf("config: Put: invalid tenantID %q", tenantID)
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

// Close stops every watcher. Idempotent.
func (m *Manager) Close() error {
	m.mu.Lock()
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

// Load blocks until the first successful read of the tenant document, then
// returns nil; returns ctx.Err() if ctx is done first.
func (t *Tenant) Load(ctx context.Context) error {
	select {
	case <-t.loadedCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// stop cancels the watcher and waits for its loop to exit.
func (t *Tenant) stop() {
	t.cancel()
	<-t.done
}
