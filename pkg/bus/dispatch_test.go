package bus

import (
	"context"
	"errors"
	"testing"
)

func TestMatchPatterns(t *testing.T) {
	cases := []struct {
		pattern string
		typ     Type
		want    bool
	}{
		{"*", "anything.at.all", true},
		{"agent.*", "agent.user_input", true},
		{"agent.*", "agent.", true},
		{"agent.*", "tools.completed", false},
		{"tools.completed", "tools.completed", true},
		{"tools.completed", "tools.completed.extra", false},
	}
	for _, tc := range cases {
		if got := match(tc.pattern, tc.typ); got != tc.want {
			t.Errorf("match(%q, %q) = %v, want %v", tc.pattern, tc.typ, got, tc.want)
		}
	}
}

func TestDispatcherAcquireQueueAfterClose(t *testing.T) {
	d := newDispatcher("t-dispatch")
	q, unlock, ok := d.acquireQueue("a1")
	if !ok || q == nil || unlock == nil {
		t.Fatalf("acquireQueue before close = (q=%v, unlockNonNil=%v, ok=%v), want valid queue", q, unlock != nil, ok)
	}
	unlock()

	if err := d.close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if q2, unlock2, ok2 := d.acquireQueue("a1"); ok2 || q2 != nil || unlock2 != nil {
		t.Fatalf("acquireQueue after close = (q=%v, unlockNonNil=%v, ok=%v), want (nil, false, false)", q2, unlock2 != nil, ok2)
	}
	if _, err := d.publish(context.Background(), "ev.test", "a1", "", nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("publish after close = %v, want ErrClosed", err)
	}
}
