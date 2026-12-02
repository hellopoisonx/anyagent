package bus

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestManagerOnTenantBarrierAndPublishSubscribe(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()

	var hooked atomic.Int32
	var closed atomic.Int32
	gotCh := make(chan string, 1)
	mgr.OnTenant(func(tenantID string, b *Bus) {
		hooked.Add(1)
		if _, err := Subscribe[string](context.Background(), b, "ping", func(_ context.Context, e Event[string]) error {
			gotCh <- tenantID + ":" + e.Payload
			return nil
		}); err != nil {
			t.Errorf("Subscribe: %v", err)
		}
	})
	mgr.OnCloseTenant(func(string) {
		closed.Add(1)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if _, err := Publish(ctx, mgr.Bus("tenant-a"), "ping", "agt-1", "hello"); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	select {
	case got := <-gotCh:
		if got != "tenant-a:hello" {
			t.Fatalf("got = %q, want tenant-a:hello", got)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for OnTenant subscriber")
	}
	if hooked.Load() != 1 {
		t.Fatalf("hooked = %d, want 1", hooked.Load())
	}
	if tenants := mgr.Tenants(); len(tenants) != 1 || tenants[0] != "tenant-a" {
		t.Fatalf("Tenants = %v, want [tenant-a]", tenants)
	}

	mgr.CloseTenant("tenant-a")
	if closed.Load() != 1 {
		t.Fatalf("closed = %d, want 1", closed.Load())
	}
}

func TestManagerCloseTenantNoOpWhenAbsent(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()

	var mu sync.Mutex
	var closedTenants []string
	mgr.OnCloseTenant(func(tid string) {
		mu.Lock()
		closedTenants = append(closedTenants, tid)
		mu.Unlock()
	})

	mgr.CloseTenant("")
	mgr.CloseTenant("never-created")
	mu.Lock()
	if len(closedTenants) != 0 {
		t.Fatalf("absent CloseTenant fired hooks: %v", closedTenants)
	}
	mu.Unlock()

	_ = mgr.Bus("tenant-x")
	mgr.CloseTenant("tenant-x")
	mgr.CloseTenant("tenant-x") // second close is absent -> must not re-fire

	mu.Lock()
	defer mu.Unlock()
	if len(closedTenants) != 1 || closedTenants[0] != "tenant-x" {
		t.Fatalf("closedTenants = %v, want [tenant-x]", closedTenants)
	}
}

func TestManagerCloseWaitsForInFlightTenantHook(t *testing.T) {
	mgr := NewManager()

	hookStarted := make(chan struct{})
	releaseHook := make(chan struct{})
	var hookFinished atomic.Bool
	var closeHookSawFinished atomic.Bool
	closeHookFired := make(chan struct{})

	mgr.OnTenant(func(_ string, _ *Bus) {
		close(hookStarted)
		<-releaseHook
		hookFinished.Store(true)
	})
	mgr.OnCloseTenant(func(_ string) {
		closeHookSawFinished.Store(hookFinished.Load())
		close(closeHookFired)
	})

	busDone := make(chan struct{})
	go func() {
		defer close(busDone)
		_ = mgr.Bus("t-init")
	}()
	<-hookStarted

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- mgr.Close()
	}()

	select {
	case <-closeHookFired:
		t.Fatal("OnCloseTenant fired before in-flight TenantHook finished")
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseHook)
	<-busDone
	if err := <-closeDone; err != nil {
		t.Fatalf("Manager.Close: %v", err)
	}
	<-closeHookFired
	if !closeHookSawFinished.Load() {
		t.Fatal("OnCloseTenant ran before TenantHook completed")
	}
}

func TestManagerOnTenantConcurrentWithInitDoesNotSkipTenant(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()

	hook1Started := make(chan struct{})
	releaseHook1 := make(chan struct{})
	var hook2Calls atomic.Int32
	var hook2SawBeforeReturn atomic.Bool

	mgr.OnTenant(func(_ string, _ *Bus) {
		close(hook1Started)
		<-releaseHook1
	})

	busDone := make(chan *Bus, 1)
	go func() {
		b := mgr.Bus("t-concurrent")
		hook2SawBeforeReturn.Store(hook2Calls.Load() == 1)
		busDone <- b
	}()
	<-hook1Started

	// Register hook2 while t-concurrent is mid-initialization in initWait.
	mgr.OnTenant(func(tid string, _ *Bus) {
		if tid == "t-concurrent" {
			hook2Calls.Add(1)
		}
	})

	close(releaseHook1)
	select {
	case <-busDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Manager.Bus")
	}

	if got := hook2Calls.Load(); got != 1 {
		t.Fatalf("hook2 calls = %d, want 1", got)
	}
	if !hook2SawBeforeReturn.Load() {
		t.Fatal("Manager.Bus returned before concurrently registered OnTenant hook completed")
	}
}

func TestManagerPostCloseBusAndOnTenant(t *testing.T) {
	mgr := NewManager()
	if err := mgr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	var lateHookCalls atomic.Int32
	mgr.OnTenant(func(string, *Bus) { lateHookCalls.Add(1) })
	b := mgr.Bus("after-close")
	if lateHookCalls.Load() != 0 {
		t.Fatalf("OnTenant after Close ran %d times, want 0", lateHookCalls.Load())
	}
	if _, err := Subscribe[string](context.Background(), b, "*", func(context.Context, Event[string]) error {
		return nil
	}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Subscribe on post-Close Bus = %v, want ErrClosed", err)
	}
	if _, err := Publish(context.Background(), b, "x.y", "a1", "v"); !errors.Is(err, ErrClosed) {
		t.Fatalf("Publish on post-Close Bus = %v, want ErrClosed", err)
	}
}
