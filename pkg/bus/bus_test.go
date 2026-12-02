package bus

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

type (
	textPayload struct{ Text string }
	numPayload  struct{ N int }
	strPayload  struct{ N string }
)

// subText subscribes a handler forwarding matching events into ch.
func subText(t *testing.T, b *Bus, pattern string, ch chan Event[textPayload]) func() {
	t.Helper()
	unsub, err := Subscribe(context.Background(), b, pattern, func(_ context.Context, e Event[textPayload]) error {
		ch <- e
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe(%q): %v", pattern, err)
	}
	return unsub
}

func recvEvent[T any](t *testing.T, ch <-chan T, within time.Duration) T {
	t.Helper()
	select {
	case e := <-ch:
		return e
	case <-time.After(within):
		t.Fatalf("timed out waiting for event after %s", within)
		var zero T
		return zero
	}
}

func assertSilent[T any](t *testing.T, ch <-chan T, within time.Duration) {
	t.Helper()
	select {
	case e := <-ch:
		t.Fatalf("unexpected event: %+v", e)
	case <-time.After(within):
	}
}

func TestPublishSubscribe(t *testing.T) {
	b := New()
	defer b.Close()
	ch := make(chan Event[textPayload], 1)
	subText(t, b, "agent.user_input", ch)

	seq, err := Publish(context.Background(), b, "agent.user_input", "a1", textPayload{Text: "hi"})
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	e := recvEvent(t, ch, time.Second)
	if e.Payload != (textPayload{Text: "hi"}) {
		t.Errorf("payload = %+v, want {hi}", e.Payload)
	}
	if e.Seq != seq {
		t.Errorf("Seq = %d, want %d", e.Seq, seq)
	}
	if e.AgentID != "a1" {
		t.Errorf("AgentID = %q, want %q", e.AgentID, "a1")
	}
	if e.Type != "agent.user_input" {
		t.Errorf("Type = %q, want %q", e.Type, "agent.user_input")
	}
}

func TestPerAgentOrdering(t *testing.T) {
	b := New()
	defer b.Close()
	ch := make(chan Event[textPayload], 64)
	subText(t, b, "agent.tick", ch)

	for i := range 50 {
		if _, err := Publish(context.Background(), b, "agent.tick", "a1", textPayload{Text: strconv.Itoa(i)}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
	}
	last := uint64(0)
	for i := range 50 {
		e := recvEvent(t, ch, time.Second)
		if e.Seq <= last {
			t.Fatalf("event %d: Seq %d not strictly increasing (previous %d)", i, e.Seq, last)
		}
		last = e.Seq
	}
}

func TestTenantIsolation(t *testing.T) {
	m := NewManager()
	defer m.Close()
	b1, b2 := m.Bus("t1"), m.Bus("t2")
	ch1 := make(chan Event[textPayload], 4)
	ch2 := make(chan Event[textPayload], 4)
	subText(t, b1, "*", ch1)
	subText(t, b2, "*", ch2)

	if _, err := Publish(context.Background(), b1, "agent.user_input", "a1", textPayload{Text: "x"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	e := recvEvent(t, ch1, time.Second)
	if e.Payload != (textPayload{Text: "x"}) {
		t.Errorf("t1 payload = %+v, want {x}", e.Payload)
	}
	assertSilent(t, ch2, 200*time.Millisecond)
}

func TestPatterns(t *testing.T) {
	b := New()
	defer b.Close()
	chStar := make(chan Event[textPayload], 8)
	chAgent := make(chan Event[textPayload], 8)
	chExact := make(chan Event[textPayload], 8)
	subText(t, b, "*", chStar)
	subText(t, b, "agent.*", chAgent)
	subText(t, b, "tool.done", chExact)

	ctx := context.Background()
	if _, err := Publish(ctx, b, "agent.user_input", "a1", textPayload{Text: "u"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if _, err := Publish(ctx, b, "tool.done", "a1", textPayload{Text: "t"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	// Same AgentID → single FIFO queue → deterministic arrival order.
	e1 := recvEvent(t, chStar, time.Second)
	e2 := recvEvent(t, chStar, time.Second)
	if e1.Type != "agent.user_input" || e2.Type != "tool.done" {
		t.Errorf("star got %q, %q", e1.Type, e2.Type)
	}
	if e := recvEvent(t, chAgent, time.Second); e.Type != "agent.user_input" {
		t.Errorf("agent.* got %q, want agent.user_input", e.Type)
	}
	assertSilent(t, chAgent, 200*time.Millisecond) // must NOT see tool.done
	if e := recvEvent(t, chExact, time.Second); e.Type != "tool.done" {
		t.Errorf("exact got %q, want tool.done", e.Type)
	}
	assertSilent(t, chExact, 200*time.Millisecond) // must NOT see agent.user_input
}

func TestDecodeMismatchIsolation(t *testing.T) {
	b := New()
	defer b.Close()
	got := make(chan Event[numPayload], 4)
	bad := make(chan Event[strPayload], 4)
	if _, err := Subscribe[numPayload](context.Background(), b, "x.y", func(ctx context.Context, e Event[numPayload]) error {
		got <- e
		return nil
	}); err != nil {
		t.Fatalf("Subscribe num: %v", err)
	}
	if _, err := Subscribe[strPayload](context.Background(), b, "x.y", func(ctx context.Context, e Event[strPayload]) error {
		bad <- e
		return nil
	}); err != nil {
		t.Fatalf("Subscribe str: %v", err)
	}

	ctx := context.Background()
	if _, err := Publish(ctx, b, "x.y", "a1", numPayload{N: 42}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if e := recvEvent(t, got, time.Second); e.Payload.N != 42 {
		t.Errorf("N = %d, want 42", e.Payload.N)
	}
	assertSilent(t, bad, 200*time.Millisecond) // mismatched subscriber skipped

	// Dispatch continues after the decode failure.
	if _, err := Publish(ctx, b, "x.y", "a1", numPayload{N: 43}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if e := recvEvent(t, got, time.Second); e.Payload.N != 43 {
		t.Errorf("N = %d, want 43", e.Payload.N)
	}
}

func TestHandlerFaultIsolation(t *testing.T) {
	b := New()
	defer b.Close()
	if _, err := Subscribe[textPayload](context.Background(), b, "f.g", func(ctx context.Context, e Event[textPayload]) error {
		panic("boom")
	}); err != nil {
		t.Fatalf("Subscribe panic: %v", err)
	}
	if _, err := Subscribe[textPayload](context.Background(), b, "f.g", func(ctx context.Context, e Event[textPayload]) error {
		return errors.New("handler failure")
	}); err != nil {
		t.Fatalf("Subscribe err: %v", err)
	}
	ch := make(chan Event[textPayload], 4)
	subText(t, b, "f.g", ch)

	ctx := context.Background()
	for i, want := range []string{"one", "two"} {
		if _, err := Publish(ctx, b, "f.g", "a1", textPayload{Text: want}); err != nil {
			t.Fatalf("Publish %d: %v", i, err)
		}
		if e := recvEvent(t, ch, time.Second); e.Payload.Text != want {
			t.Errorf("event %d: Text = %q, want %q", i, e.Payload.Text, want)
		}
	}
}

func TestUnsubscribeAndClose(t *testing.T) {
	b := New()
	ch := make(chan Event[textPayload], 4)
	un := subText(t, b, "u.i", ch)

	ctx := context.Background()
	if _, err := Publish(ctx, b, "u.i", "a1", textPayload{Text: "first"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if e := recvEvent(t, ch, time.Second); e.Payload.Text != "first" {
		t.Errorf("Text = %q, want first", e.Payload.Text)
	}

	un()
	un() // idempotent
	if _, err := Publish(ctx, b, "u.i", "a1", textPayload{Text: "second"}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	assertSilent(t, ch, 200*time.Millisecond)

	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := b.Close(); err != nil { // idempotent
		t.Fatalf("second Close: %v", err)
	}
	if _, err := Publish(ctx, b, "u.i", "a1", textPayload{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Publish after Close: err = %v, want ErrClosed", err)
	}
}

func TestSubscribeClosedBusAndCanceledContext(t *testing.T) {
	b := New()
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := Subscribe[textPayload](canceledCtx, b, "x.y", func(context.Context, Event[textPayload]) error {
		return nil
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Subscribe(canceled) err = %v, want context.Canceled", err)
	}

	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := Subscribe[textPayload](context.Background(), b, "x.y", func(context.Context, Event[textPayload]) error {
		return nil
	}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Subscribe(closed) err = %v, want ErrClosed", err)
	}
}

func TestOnCloseUnregisterAndPostClose(t *testing.T) {
	b := New()
	var removedCalls, keptCalls, lateCalls atomic.Int32
	unreg := b.OnClose(func() { removedCalls.Add(1) })
	b.OnClose(func() { keptCalls.Add(1) })

	unreg()
	unreg() // idempotent
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if removedCalls.Load() != 0 {
		t.Fatalf("unregistered OnClose fired %d times, want 0", removedCalls.Load())
	}
	if keptCalls.Load() != 1 {
		t.Fatalf("kept OnClose fired %d times, want 1", keptCalls.Load())
	}

	lateUnreg := b.OnClose(func() { lateCalls.Add(1) })
	lateUnreg()
	if lateCalls.Load() != 1 {
		t.Fatalf("post-Close OnClose fired %d times, want 1", lateCalls.Load())
	}
}

func TestValidateTenantID(t *testing.T) {
	for _, valid := range []string{"default", "tenant-1", "org.team_2"} {
		if err := ValidateTenantID(valid); err != nil {
			t.Errorf("ValidateTenantID(%q) = %v, want nil", valid, err)
		}
	}
	for _, invalid := range []string{"", ".", "..", "a/b", "a\\b", "a..b", "bad\nid", "bad\x00id"} {
		if err := ValidateTenantID(invalid); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("ValidateTenantID(%q) = %v, want ErrInvalidArgument", invalid, err)
		}
	}
}
