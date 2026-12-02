package bus

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestManagerCloseTenantSerializesConcurrentRecreate(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()

	hookStarted := make(chan struct{})
	var startOnce sync.Once
	releaseHook := make(chan struct{})
	var closeOrder []string
	var mu sync.Mutex

	mgr.OnCloseTenant(func(tid string) {
		mu.Lock()
		closeOrder = append(closeOrder, "close-start:"+tid)
		mu.Unlock()
		startOnce.Do(func() { close(hookStarted) })
		<-releaseHook
		mu.Lock()
		closeOrder = append(closeOrder, "close-end:"+tid)
		mu.Unlock()
	})

	b1 := mgr.Bus("t1")
	var recreated atomic.Pointer[Bus]
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		mgr.CloseTenant("t1")
	}()

	<-hookStarted

	recreateDone := make(chan struct{})
	go func() {
		defer close(recreateDone)
		b2 := mgr.Bus("t1")
		mu.Lock()
		closeOrder = append(closeOrder, "recreated")
		mu.Unlock()
		recreated.Store(b2)
	}()

	// Bus("t1") must block until CloseTenant finishes teardown.
	select {
	case <-recreateDone:
		t.Fatal("Bus(t1) returned before concurrent CloseTenant finished teardown")
	case <-time.After(30 * time.Millisecond):
	}

	close(releaseHook)
	wg.Wait()
	<-recreateDone

	b2 := recreated.Load()
	if b2 == nil || b2 == b1 {
		t.Fatalf("expected fresh recreated bus, got same=%v", b2 == b1)
	}
	if _, err := Publish(context.Background(), b2, "test.ok", "a1", "hi"); err != nil {
		t.Fatalf("recreated bus should be usable, got err=%v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(closeOrder) != 3 || closeOrder[0] != "close-start:t1" || closeOrder[1] != "close-end:t1" || closeOrder[2] != "recreated" {
		t.Fatalf("unexpected order: %v", closeOrder)
	}
}
