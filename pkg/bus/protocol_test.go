package bus

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestManagerOnTenantBarrierAndCallReply(t *testing.T) {
	mgr := NewManager()
	defer mgr.Close()

	var hooked atomic.Int32
	var closed atomic.Int32
	mgr.OnTenant(func(tenantID string, b *Bus) {
		hooked.Add(1)
		Subscribe[SessionGetRequest](b, string(EventSessionGet), func(_ context.Context, e Event[SessionGetRequest]) error {
			return Reply(b, e.TraceID, http.StatusOK, SessionSummary{
				ID:       e.Payload.ID,
				TenantID: tenantID,
			}, "")
		})
	})
	mgr.OnCloseTenant(func(string) {
		closed.Add(1)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	status, got, errMsg, err := Call[SessionGetRequest, SessionSummary](ctx, mgr.Bus("tenant-a"), EventSessionGet, SessionGetRequest{ID: "agt-1"})
	if err != nil || status != http.StatusOK || errMsg != "" {
		t.Fatalf("Call = (%d, %+v, %q, %v), want 200 OK", status, got, errMsg, err)
	}
	if got.ID != "agt-1" || got.TenantID != "tenant-a" {
		t.Fatalf("got = %+v, want agt-1/tenant-a", got)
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
