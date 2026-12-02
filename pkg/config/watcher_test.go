package config

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/spf13/viper"
	"go.uber.org/zap"

	"anyagent/pkg/bus"
)

func TestWatchInitialPollStopsImmediatelyWhenBusClosed(t *testing.T) {
	fr := &fakeRemote{
		docs:      map[string][]byte{"/anyagent/config/t1": []byte(`{"a":1}`)},
		errs:      make(map[string]error),
		errCounts: make(map[string]int),
	}
	oldRemote := viper.RemoteConfig
	viper.RemoteConfig = fr
	t.Cleanup(func() { viper.RemoteConfig = oldRemote })

	buses := bus.NewManager()
	_ = buses.Close()

	m, err := NewManager(Options{
		Endpoints: []string{"http://127.0.0.1:2379"},
		Interval:  time.Hour,
		Logger:    zap.NewNop(),
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	m.AttachManager(buses)
	t.Cleanup(func() { _ = m.Close() })

	tn := m.Tenant("t1")
	select {
	case <-tn.done:
	case <-time.After(2 * time.Second):
		t.Fatal("watcher did not exit immediately when initial poll failed with closed bus")
	}
}

func TestWatcherStopOnPublishErrAndDiff(t *testing.T) {
	b := bus.NewManager().Bus("t1")
	tn := newTenant("t1", "/anyagent/config/t1", b, []string{"http://127.0.0.1:2379"}, time.Second, zap.NewNop())
	defer tn.cancel()

	if tn.stopOnPublishErr(nil) {
		t.Error("stopOnPublishErr(nil) = true, want false")
	}
	if tn.stopOnPublishErr(errors.New("transient")) {
		t.Error("stopOnPublishErr(transient) = true, want false")
	}
	if !tn.stopOnPublishErr(bus.ErrClosed) {
		t.Error("stopOnPublishErr(bus.ErrClosed) = false, want true")
	}
	if !tn.stopOnPublishErr(fmt.Errorf("wrapped: %w", bus.ErrClosed)) {
		t.Error("stopOnPublishErr(wrapped bus.ErrClosed) = false, want true")
	}

	tn.cancel()
	if !tn.stopOnPublishErr(errors.New("any error after cancel")) {
		t.Error("stopOnPublishErr after ctx cancel = false, want true")
	}

	if got := diff("t1", map[string]any{"a": 1}, map[string]any{"a": 1}); got != nil {
		t.Errorf("diff identical = %+v, want nil", got)
	}
	ch := diff("t1",
		map[string]any{"keep": "same", "drop": 1, "mod": map[string]any{"nested": 1}},
		map[string]any{"keep": "same", "add": true, "mod": map[string]any{"nested": 2}},
	)
	if ch == nil {
		t.Fatal("diff = nil, want changes")
	}
	if !slices.Equal(ch.Keys, []string{"add", "drop", "mod"}) {
		t.Errorf("Keys = %v, want [add drop mod]", ch.Keys)
	}
	if _, exists := ch.Old["add"]; exists {
		t.Errorf("Old unexpectedly contains added key: %v", ch.Old)
	}
	if _, exists := ch.New["drop"]; exists {
		t.Errorf("New unexpectedly contains removed key: %v", ch.New)
	}
	if ch.Old["drop"] != 1 || ch.New["add"] != true {
		t.Errorf("Old=%v New=%v", ch.Old, ch.New)
	}
}

func TestWatcherStopsWhenBusClosedAfterLoad(t *testing.T) {
	m, fr := newTestManager(t, map[string][]byte{
		"/anyagent/config/t1": []byte(`{"a":1}`),
	})
	tn := m.Tenant("t1")
	loadOK(t, tn)

	m.buses.CloseTenant("t1")
	fr.setDoc("/anyagent/config/t1", []byte(`{"a":2}`))
	select {
	case <-tn.done:
	case <-time.After(2 * time.Second):
		t.Fatal("watcher did not exit after tenant bus closed on change")
	}
}

func TestWaitLoadedUnblocksOnClose(t *testing.T) {
	startWaiter := func(tn *Tenant) <-chan error {
		started := make(chan struct{})
		errCh := make(chan error, 1)
		go func() {
			close(started)
			errCh <- tn.WaitLoaded(context.Background())
		}()
		<-started
		runtime.Gosched()
		select {
		case err := <-errCh:
			t.Fatalf("WaitLoaded returned prematurely before close: %v", err)
		default:
		}
		return errCh
	}

	t.Run("CloseTenant", func(t *testing.T) {
		m, _ := newTestManager(t, map[string][]byte{})
		tn := m.Tenant("t1")
		errCh := startWaiter(tn)
		m.CloseTenant("t1")
		select {
		case err := <-errCh:
			if !errors.Is(err, ErrClosed) {
				t.Errorf("WaitLoaded after CloseTenant = %v, want ErrClosed", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("WaitLoaded hung after CloseTenant")
		}
	})

	t.Run("ManagerClose", func(t *testing.T) {
		m, _ := newTestManager(t, map[string][]byte{})
		tn := m.Tenant("t1")
		errCh := startWaiter(tn)
		_ = m.Close()
		select {
		case err := <-errCh:
			if !errors.Is(err, ErrClosed) {
				t.Errorf("WaitLoaded after Manager.Close = %v, want ErrClosed", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("WaitLoaded hung after Manager.Close")
		}
	})

	t.Run("AlreadyLoadedThenClose", func(t *testing.T) {
		m, _ := newTestManager(t, map[string][]byte{
			"/anyagent/config/t1": []byte(`{"a":1}`),
		})
		tn := m.Tenant("t1")
		loadOK(t, tn)
		_ = m.Close()
		if err := tn.WaitLoaded(context.Background()); err != nil {
			t.Errorf("WaitLoaded after load+Close = %v, want nil", err)
		}
	})
}
