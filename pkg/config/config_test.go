package config

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	crypt "github.com/sagikazarmark/crypt/config"
	"github.com/spf13/viper"
	"go.uber.org/zap"

	"anyagent/pkg/bus"
)

// fakeRemote replaces the exported viper.RemoteConfig global (restored via
// defer in newTestManager) and backs both viper remote reads and fakeCM
// writes with one in-memory key/value store. Tests within the package run
// serially (no t.Parallel), so the global swap is safe.
type fakeRemote struct {
	mu   sync.Mutex
	docs map[string][]byte
	errs map[string]error // per-key sticky error, wins over docs
}

func (f *fakeRemote) setDoc(key string, doc []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.docs[key] = doc
	delete(f.errs, key)
}

func (f *fakeRemote) setErr(key string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errs[key] = err
}

func (f *fakeRemote) get(key string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err, ok := f.errs[key]; ok {
		return nil, err
	}
	doc, ok := f.docs[key]
	if !ok {
		// Mirrors crypt's etcd3 backend error for a missing key.
		return nil, fmt.Errorf("getting from etcd with key [%s], res count 0 not equal to 1", key)
	}
	return doc, nil
}

func (f *fakeRemote) Get(rp viper.RemoteProvider) (io.Reader, error) {
	b, err := f.get(rp.Path())
	if err != nil {
		return nil, err
	}
	return bytes.NewReader(b), nil
}

func (f *fakeRemote) Watch(rp viper.RemoteProvider) (io.Reader, error) { return f.Get(rp) }

func (f *fakeRemote) WatchChannel(viper.RemoteProvider) (<-chan *viper.RemoteResponse, chan bool) {
	return nil, nil
}

// fakeCM injects into Manager's unexported cm field so Put lands in the
// same store the viper reads see. Only Set is implemented; the rest are
// unused by the package.
type fakeCM struct{ r *fakeRemote }

func (f *fakeCM) Get(string) ([]byte, error)         { return nil, errors.New("fakeCM: Get unused") }
func (f *fakeCM) List(string) (crypt.KVPairs, error) { return nil, errors.New("fakeCM: List unused") }
func (f *fakeCM) Watch(string, chan bool) <-chan *crypt.Response {
	return nil
}
func (f *fakeCM) Set(key string, value []byte) error { f.r.setDoc(key, value); return nil }

// newTestManager builds a Manager with 10ms polling against fakeRemote and
// registers cleanups restoring viper.RemoteConfig (after all watchers are
// stopped) and closing the manager.
func newTestManager(t *testing.T, docs map[string][]byte) (*Manager, *fakeRemote) {
	t.Helper()
	fr := &fakeRemote{docs: docs, errs: make(map[string]error)}
	oldRemote := viper.RemoteConfig
	viper.RemoteConfig = fr
	t.Cleanup(func() { viper.RemoteConfig = oldRemote })
	m, err := NewManager(Options{
		Endpoints: []string{"http://127.0.0.1:2379"},
		Interval:  10 * time.Millisecond,
		Logger:    zap.NewNop(),
	}, bus.NewManager())
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	m.cm = &fakeCM{r: fr}
	t.Cleanup(func() { _ = m.Close() })
	return m, fr
}

func subscribe[T any](t *testing.T, b *bus.Bus, pattern string) <-chan bus.Event[T] {
	t.Helper()
	ch := make(chan bus.Event[T], 32)
	unsub := bus.Subscribe[T](b, pattern, func(_ context.Context, e bus.Event[T]) error {
		ch <- e
		return nil
	})
	t.Cleanup(unsub)
	return ch
}

func recvEvent[T any](t *testing.T, ch <-chan bus.Event[T], want bus.Type, d time.Duration) bus.Event[T] {
	t.Helper()
	select {
	case e := <-ch:
		if e.Type != want {
			t.Fatalf("event type = %q, want %q", e.Type, want)
		}
		return e
	case <-time.After(d):
		t.Fatalf("no %q event within %v", want, d)
		return bus.Event[T]{}
	}
}

// assertQuiet fails if any event arrives on ch within the window.
func assertQuiet[T any](t *testing.T, ch <-chan bus.Event[T], window time.Duration, what string) {
	t.Helper()
	select {
	case e := <-ch:
		t.Fatalf("%s: unexpected event %q", what, e.Type)
	case <-time.After(window):
	}
}

func eventually(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", d, what)
}

func loadOK(t *testing.T, tn *Tenant) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := tn.Load(ctx); err != nil {
		t.Fatalf("Tenant(%q).Load: %v", tn.ID(), err)
	}
}

func mustPanic(t *testing.T, what string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("expected panic: %s", what)
		}
	}()
	fn()
}

func TestTenantLoadAndLoadedEvent(t *testing.T) {
	m, _ := newTestManager(t, map[string][]byte{
		"/anyagent/config/t1": []byte(`{"a":1,"b":2}`),
	})
	// Subscribe before Tenant so the initial config.loaded cannot race us.
	ch := subscribe[Loaded](t, m.buses.Bus("t1"), "config.loaded")
	tn := m.Tenant("t1")
	loadOK(t, tn)

	e := recvEvent[Loaded](t, ch, EventLoaded, 2*time.Second)
	if e.AgentID != "" {
		t.Errorf("AgentID = %q, want empty (tenant-level event)", e.AgentID)
	}
	if !slices.Equal(e.Payload.Keys, []string{"a", "b"}) {
		t.Errorf("Keys = %v, want [a b]", e.Payload.Keys)
	}
	if got := tn.Get("A"); got != float64(1) { // case-insensitive lookup
		t.Errorf("Get(\"A\") = %v, want 1", got)
	}
	if got := tn.Get("missing"); got != nil {
		t.Errorf("Get(\"missing\") = %v, want nil", got)
	}
}

func TestChangeDetectionAndPayload(t *testing.T) {
	m, fr := newTestManager(t, map[string][]byte{
		"/anyagent/config/t1": []byte(`{"a":1,"b":2}`),
	})
	cch := subscribe[Changed](t, m.buses.Bus("t1"), "config.changed")
	tn := m.Tenant("t1")
	loadOK(t, tn)

	fr.setDoc("/anyagent/config/t1", []byte(`{"a":3,"b":2}`))
	e := recvEvent[Changed](t, cch, EventChanged, 2*time.Second)
	p := e.Payload
	if !slices.Equal(p.Keys, []string{"a"}) {
		t.Errorf("Keys = %v, want [a]", p.Keys)
	}
	if len(p.Old) != 1 || p.Old["a"] != float64(1) {
		t.Errorf("Old = %v, want map[a:1]", p.Old)
	}
	if len(p.New) != 1 || p.New["a"] != float64(3) {
		t.Errorf("New = %v, want map[a:3]", p.New)
	}
	eventually(t, 2*time.Second, "snapshot reflects change", func() bool {
		return tn.All()["a"] == float64(3)
	})
}

func TestRemovedKeyNoStale(t *testing.T) {
	m, fr := newTestManager(t, map[string][]byte{
		"/anyagent/config/t1": []byte(`{"a":1,"b":2}`),
	})
	cch := subscribe[Changed](t, m.buses.Bus("t1"), "config.changed")
	tn := m.Tenant("t1")
	loadOK(t, tn)

	// "b" removed. A reused viper instance would merge and resurrect it.
	fr.setDoc("/anyagent/config/t1", []byte(`{"a":2}`))
	e := recvEvent[Changed](t, cch, EventChanged, 2*time.Second)
	p := e.Payload
	if !slices.Equal(p.Keys, []string{"a", "b"}) {
		t.Errorf("Keys = %v, want [a b]", p.Keys)
	}
	if p.Old["b"] != float64(2) {
		t.Errorf("Old = %v, want map[a:1 b:2]", p.Old)
	}
	if _, ok := p.New["b"]; ok {
		t.Errorf("New contains removed key \"b\": %v", p.New)
	}
	if p.New["a"] != float64(2) {
		t.Errorf("New = %v, want map[a:2]", p.New)
	}
	eventually(t, 2*time.Second, "snapshot dropped \"b\"", func() bool {
		_, ok := tn.All()["b"]
		return !ok
	})
}

func TestTenantIsolation(t *testing.T) {
	m, fr := newTestManager(t, map[string][]byte{
		"/anyagent/config/t1": []byte(`{"x":1}`),
		"/anyagent/config/t2": []byte(`{"y":1}`),
	})
	ch1 := subscribe[Changed](t, m.buses.Bus("t1"), "config.changed")
	ch2 := subscribe[Changed](t, m.buses.Bus("t2"), "config.changed")
	t1, t2 := m.Tenant("t1"), m.Tenant("t2")
	loadOK(t, t1)
	loadOK(t, t2)

	fr.setDoc("/anyagent/config/t1", []byte(`{"x":2}`))
	e := recvEvent[Changed](t, ch1, EventChanged, 2*time.Second)
	if e.Payload.TenantID != "t1" {
		t.Errorf("TenantID = %q, want t1", e.Payload.TenantID)
	}
	assertQuiet(t, ch2, 300*time.Millisecond, "t2 bus")
}

func TestPollErrorRetainsSnapshot(t *testing.T) {
	m, fr := newTestManager(t, map[string][]byte{
		"/anyagent/config/t1": []byte(`{"a":1}`),
	})
	cch := subscribe[Changed](t, m.buses.Bus("t1"), "config.changed")
	tn := m.Tenant("t1")
	loadOK(t, tn)

	// Source error (etcd unreachable / read failure): no event, old snapshot kept.
	fr.setErr("/anyagent/config/t1", errors.New("etcd down"))
	time.Sleep(30 * time.Millisecond) // ≥ 3 poll intervals
	if got := tn.All()["a"]; got != float64(1) {
		t.Fatalf("snapshot changed during poll errors: Get(a) = %v", got)
	}
	assertQuiet(t, cch, 100*time.Millisecond, "during poll errors")

	// Recovery publishes the accumulated change.
	fr.setDoc("/anyagent/config/t1", []byte(`{"a":5}`))
	e := recvEvent[Changed](t, cch, EventChanged, 2*time.Second)
	if !slices.Equal(e.Payload.Keys, []string{"a"}) || e.Payload.New["a"] != float64(5) {
		t.Errorf("recovery payload = %+v, want keys [a] new 5", e.Payload)
	}

	// A tenant whose key never exists: Load times out, zero events.
	ch2l := subscribe[Loaded](t, m.buses.Bus("t2"), "config.loaded")
	ch2c := subscribe[Changed](t, m.buses.Bus("t2"), "config.changed")
	tn2 := m.Tenant("t2")
	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	if err := tn2.Load(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Load on missing key = %v, want context.DeadlineExceeded", err)
	}
	if got := tn2.Get("x"); got != nil {
		t.Errorf("Get on unloaded tenant = %v, want nil", got)
	}
	if tn2.All() != nil {
		t.Errorf("All on unloaded tenant = %v, want nil", tn2.All())
	}
	if err := tn2.Unmarshal(&struct{}{}); !errors.Is(err, ErrNotLoaded) {
		t.Errorf("Unmarshal on unloaded tenant = %v, want ErrNotLoaded", err)
	}
	assertQuiet(t, ch2l, 300*time.Millisecond, "t2 loaded")
	assertQuiet(t, ch2c, 300*time.Millisecond, "t2 changed")
}

func TestPutRoundTrip(t *testing.T) {
	m, fr := newTestManager(t, map[string][]byte{})
	lch := subscribe[Loaded](t, m.buses.Bus("t1"), "config.loaded")
	tn := m.Tenant("t1")

	if err := m.Put("t1", []byte(`{"k":"v"}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	// Fake store received the doc under the default-prefix key.
	if b, err := fr.get("/anyagent/config/t1"); err != nil || string(b) != `{"k":"v"}` {
		t.Fatalf("fake store = %q, %v", b, err)
	}
	loadOK(t, tn)
	recvEvent[Loaded](t, lch, EventLoaded, 2*time.Second)
	if got := tn.Get("k"); got != "v" {
		t.Errorf("Get(k) = %v, want v", got)
	}

	// A second Put flows through as a change event.
	cch := subscribe[Changed](t, m.buses.Bus("t1"), "config.changed")
	if err := m.Put("t1", []byte(`{"k":"v2","j":true}`)); err != nil {
		t.Fatalf("second Put: %v", err)
	}
	e := recvEvent[Changed](t, cch, EventChanged, 2*time.Second)
	if !slices.Equal(e.Payload.Keys, []string{"j", "k"}) {
		t.Errorf("Keys = %v, want [j k]", e.Payload.Keys)
	}
	if e.Payload.New["k"] != "v2" || e.Payload.New["j"] != true {
		t.Errorf("New = %v, want map[j:true k:v2]", e.Payload.New)
	}
	eventually(t, 2*time.Second, "snapshot reflects Put", func() bool {
		return tn.Get("k") == "v2" && tn.Get("j") == true
	})

	// Invalid inputs.
	for _, tc := range []struct {
		id      string
		doc     []byte
		wantSub string
	}{
		{"", []byte(`{}`), "invalid tenantID"},
		{"a/b", []byte(`{}`), "invalid tenantID"},
		{"t1", []byte(`[1,2]`), "JSON object"},
		{"t1", []byte(`null`), "JSON object"},
		{"t1", []byte(`"str"`), "JSON object"},
		{"t1", []byte(`{oops`), "JSON object"},
	} {
		err := m.Put(tc.id, tc.doc)
		if err == nil || !bytes.Contains([]byte(err.Error()), []byte(tc.wantSub)) {
			t.Errorf("Put(%q, %s) = %v, want error containing %q", tc.id, tc.doc, err, tc.wantSub)
		}
	}
}

func TestCloseStopsWatcher(t *testing.T) {
	m, fr := newTestManager(t, map[string][]byte{
		"/anyagent/config/t1": []byte(`{"a":1}`),
	})
	cch := subscribe[Changed](t, m.buses.Bus("t1"), "config.changed")
	tn := m.Tenant("t1")
	loadOK(t, tn)

	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := m.Close(); err != nil { // idempotent
		t.Fatalf("second Close: %v", err)
	}
	fr.setDoc("/anyagent/config/t1", []byte(`{"a":2}`))
	assertQuiet(t, cch, 300*time.Millisecond, "after Close")
	if got := tn.All()["a"]; got != float64(1) {
		t.Errorf("snapshot changed after Close: Get(a) = %v", got)
	}

	// CloseTenant stops only the target tenant's watcher.
	m2, fr2 := newTestManager(t, map[string][]byte{
		"/anyagent/config/t1": []byte(`{"a":1}`),
		"/anyagent/config/t2": []byte(`{"b":1}`),
	})
	ch1 := subscribe[Changed](t, m2.buses.Bus("t1"), "config.changed")
	ch2 := subscribe[Changed](t, m2.buses.Bus("t2"), "config.changed")
	t1, t2 := m2.Tenant("t1"), m2.Tenant("t2")
	loadOK(t, t1)
	loadOK(t, t2)

	m2.CloseTenant("t1")
	fr2.setDoc("/anyagent/config/t1", []byte(`{"a":9}`))
	assertQuiet(t, ch1, 300*time.Millisecond, "closed tenant")
	if got := t1.All()["a"]; got != float64(1) {
		t.Errorf("closed tenant snapshot changed: Get(a) = %v", got)
	}
	fr2.setDoc("/anyagent/config/t2", []byte(`{"b":2}`))
	e := recvEvent[Changed](t, ch2, EventChanged, 2*time.Second)
	if e.Payload.TenantID != "t2" || e.Payload.New["b"] != float64(2) {
		t.Errorf("surviving tenant payload = %+v", e.Payload)
	}
}

func TestValidation(t *testing.T) {
	if _, err := NewManager(Options{}, bus.NewManager()); err == nil {
		t.Error("NewManager without endpoints: want error")
	} else if got := err.Error(); got != "config: no etcd endpoints" {
		t.Errorf("error = %q, want %q", got, "config: no etcd endpoints")
	}
	if _, err := NewManager(Options{Endpoints: []string{"http://127.0.0.1:2379"}}, nil); err == nil {
		t.Error("NewManager with nil bus manager: want error")
	} else if got := err.Error(); got != "config: nil bus manager" {
		t.Errorf("error = %q, want %q", got, "config: nil bus manager")
	}

	m, _ := newTestManager(t, map[string][]byte{})
	mustPanic(t, "Tenant(\"\")", func() { m.Tenant("") })
	mustPanic(t, `Tenant("a/b")`, func() { m.Tenant("a/b") })
}
