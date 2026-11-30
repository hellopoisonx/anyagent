package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"

	"connectrpc.com/connect"

	"anyagent/pkg/bus"
)

// NewHTTPServer builds an HTTP/1.1 + HTTP/2 (h2c) server for one isolated
// tenant gVisor Sandbox Pod: it serves /healthz for Kubernetes probes and
// BusService for the control-plane bus bridge.
//
// When tenantID is non-empty, BusService is hard-pinned to tenantID from boot.
// When tenantID is empty (SandboxWarmPool pre-warmed Pods), /healthz reports ok
// immediately and the first BusService RPC permanently latches the Pod to the
// claiming tenant, rejecting any cross-tenant traffic thereafter.
func NewHTTPServer(addr, tenantID string) (*http.Server, *bus.Manager) {
	mgr := bus.NewManager()

	var (
		mu          sync.Mutex
		boundTenant = tenantID
		serverOpt   bus.ServerOption
	)
	if tenantID != "" {
		mgr.OnTenant(nil) // explicit: prevent any fallback hook recursion
		AttachTenant(tenantID, mgr.Bus(tenantID))
		serverOpt = bus.WithPinnedTenant(tenantID)
	} else {
		mgr.OnTenant(func(tid string, b *bus.Bus) {
			AttachTenant(tid, b)
		})
		serverOpt = bus.WithTenantAuthorizer(func(_ context.Context, header http.Header, requested string) (string, error) {
			hdr := header.Get(bus.HeaderTenantID)
			if hdr != "" && requested != "" && hdr != requested {
				return "", connect.NewError(connect.CodePermissionDenied,
					fmt.Errorf("bus: mismatched tenant header %q vs request %q", hdr, requested))
			}
			tid := requested
			if tid == "" {
				tid = hdr
			}
			if tid == "" {
				return "", connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("bus: empty tenant_id"))
			}
			mu.Lock()
			defer mu.Unlock()
			if boundTenant == "" {
				boundTenant = tid
				return tid, nil
			}
			if tid != boundTenant {
				return "", connect.NewError(connect.CodePermissionDenied,
					fmt.Errorf("bus: tenant %q forbidden on warm worker bound to %q", tid, boundTenant))
			}
			return tid, nil
		})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		tid := boundTenant
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"status":   "ok",
			"tenantID": tid,
		})
	})
	path, h := bus.NewServer(mgr, serverOpt).Handler()
	mux.Handle(path, h)

	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	return &http.Server{
		Addr:      addr,
		Handler:   mux,
		Protocols: &p,
	}, mgr
}
