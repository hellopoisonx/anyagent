package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/spf13/viper"
	"go.uber.org/zap"

	"anyagent/pkg/bus"
)

// Event types published on the tenant's bus, following the bus
// "component.action" convention.
const (
	// EventLoaded is published on the first successful read of the tenant
	// document.
	EventLoaded bus.Type = "config.loaded"
	// EventChanged is published on every subsequent change of the tenant
	// document.
	EventChanged bus.Type = "config.changed"
)

// Loaded is the payload of EventLoaded.
type Loaded struct {
	TenantID string   `json:"tenantID"`
	Keys     []string `json:"keys"` // sorted top-level keys of the initial doc
}

// Changed is the payload of EventChanged.
type Changed struct {
	TenantID string         `json:"tenantID"`
	Keys     []string       `json:"keys"` // sorted top-level keys added/removed/modified
	Old      map[string]any `json:"old"`  // previous value per changed key; key omitted if it didn't exist
	New      map[string]any `json:"new"`  // new value per changed key; key omitted if the key was removed
}

// ErrNotLoaded is returned by Tenant.Unmarshal before the first successful
// load.
var ErrNotLoaded = errors.New("config: tenant not loaded yet")

// ErrClosed is returned when a config Manager or Tenant watcher closes before
// an operation completes.
var ErrClosed = errors.New("config: closed")

// watch polls immediately, then on every Interval until the tenant is
// stopped, the manager drops the tenant, or the tenant bus is closed.
func (t *Tenant) watch() {
	defer close(t.done)
	unhook := t.bus.OnClose(t.cancel)
	defer unhook()
	if t.ctx.Err() != nil {
		return
	}
	if t.poll() {
		return
	}
	ticker := time.NewTicker(t.interval)
	defer ticker.Stop()
	for {
		select {
		case <-t.ctx.Done():
			return
		case <-ticker.C:
			if t.poll() {
				return
			}
		}
	}
}

// poll re-reads the tenant key from etcd via a fresh viper instance
// (reusing an instance would merge the new document into the old snapshot,
// resurrecting deleted keys), swaps the snapshot on change and publishes
// the appropriate event. Returns true when the loop must stop.
func (t *Tenant) poll() (stop bool) {
	v := viper.New()
	// "etcd3" is a constant in viper.SupportedRemoteProviders and the
	// endpoint string is pre-validated, so AddRemoteProvider cannot fail.
	_ = v.AddRemoteProvider("etcd3", strings.Join(t.endpoints, ";"), t.key)
	v.SetConfigType("json")
	if err := v.WatchRemoteConfig(); err != nil {
		// Missing key (crypt: "res count != 1"), unreachable etcd, invalid
		// JSON: keep the old snapshot, log, retry next interval.
		t.mu.Lock()
		loaded := t.loaded
		t.mu.Unlock()
		if loaded {
			t.log.Warn("config: poll failed; retaining previous snapshot", zapTenant(t), zap.Error(err))
		} else {
			t.log.Debug("config: initial poll failed", zapTenant(t), zap.Error(err))
		}
		return false
	}
	snap := v.AllSettings()
	raw, err := json.Marshal(snap) // canonical: map keys sorted, so byte equality is exact
	if err != nil {
		t.log.Warn("config: re-marshaling snapshot failed", zapTenant(t), zap.Error(err))
		return false
	}

	t.mu.Lock()
	if bytes.Equal(raw, t.curRaw) {
		t.mu.Unlock()
		return false
	}
	first := !t.loaded
	old := t.cur
	t.cur, t.curRaw = snap, raw
	t.loaded = true
	if first {
		close(t.loadedCh)
	}
	t.mu.Unlock()

	if first {
		payload := Loaded{TenantID: t.id, Keys: sortedKeys(snap)}
		_, err := bus.Publish(t.ctx, t.bus, EventLoaded, "", payload)
		return t.stopOnPublishErr(err)
	}
	payload := diff(t.id, old, snap)
	if payload == nil {
		return false // no top-level key changed
	}
	_, err = bus.Publish(t.ctx, t.bus, EventChanged, "", *payload)
	return t.stopOnPublishErr(err)
}

// stopOnPublishErr reports whether a publish error must stop the watch loop:
// the tenant bus is closed (ErrClosed) or the watcher context is done.
// Any other error is logged and the loop continues.
func (t *Tenant) stopOnPublishErr(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, bus.ErrClosed) || t.ctx.Err() != nil {
		return true
	}
	t.log.Warn("config: publishing event failed", zapTenant(t), zap.Error(err))
	return false
}

// diff compares the old and new snapshots on the union of their top-level
// keys, comparing each value by canonical JSON bytes. Returns nil when
// nothing changed.
func diff(tenantID string, old, new map[string]any) *Changed {
	seen := make(map[string]struct{}, len(old)+len(new))
	for k := range old {
		seen[k] = struct{}{}
	}
	for k := range new {
		seen[k] = struct{}{}
	}
	var keys []string
	ch := Changed{TenantID: tenantID}
	for k := range seen {
		var ob, nb []byte
		hasOld, hasNew := false, false
		if v, ok := old[k]; ok {
			ob, hasOld = mustJSON(v), true
		}
		if v, ok := new[k]; ok {
			nb, hasNew = mustJSON(v), true
		}
		if hasOld != hasNew || !bytes.Equal(ob, nb) {
			keys = append(keys, k)
			if hasOld {
				if ch.Old == nil {
					ch.Old = make(map[string]any)
				}
				ch.Old[k] = old[k]
			}
			if hasNew {
				if ch.New == nil {
					ch.New = make(map[string]any)
				}
				ch.New[k] = new[k]
			}
		}
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	ch.Keys = keys
	return &ch
}

// mustJSON marshals v; a viper-produced value is always marshalable, so a
// failure (impossible in practice) deterministically maps to nil.
func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		return nil
	}
	return b
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func zapTenant(t *Tenant) zap.Field { return zap.String("tenant", t.id) }
