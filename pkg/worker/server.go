package worker

import (
	"encoding/json"
	"net/http"
	"sync"

	"anyagent/pkg/bus"
)

// NewHTTPServer builds an HTTP/1.1 + HTTP/2 (h2c) server for one isolated
// tenant gVisor Sandbox Pod: it serves /healthz and /readyz for Kubernetes
// probes and BusService for the control-plane bus bridge.
//
// When tenantID is non-empty, BusService is hard-pinned to tenantID from boot.
// When tenantID is empty (SandboxWarmPool pre-warmed Pods), /healthz reports ok
// immediately and the first BusService RPC permanently latches the Pod to the
// claiming tenant, rejecting any cross-tenant traffic thereafter.
func NewHTTPServer(addr, tenantID string, opts ...Option) (*http.Server, *bus.Manager) {
	mgr := bus.NewManager()
	AttachManager(mgr, opts...)

	var cfg Service
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var (
		mu          sync.Mutex
		boundTenant = tenantID
		tenantOpt   bus.ServerOption
	)
	if tenantID != "" {
		mgr.Bus(tenantID)
		tenantOpt = bus.WithPinnedTenant(tenantID)
	} else {
		tenantOpt = bus.WithLatchingTenant(func(tid string) {
			mu.Lock()
			boundTenant = tid
			mu.Unlock()
		})
	}
	serverOpts := make([]bus.ServerOption, 0, len(cfg.busServerOpts)+1)
	serverOpts = append(serverOpts, cfg.busServerOpts...)
	serverOpts = append(serverOpts, tenantOpt)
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
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if mgr.Closed() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "not_ready", "error": "bus manager closed"})
			return
		}
		mu.Lock()
		tid := boundTenant
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{
			"status":   "ready",
			"tenantID": tid,
		})
	})
	path, h := bus.NewServer(mgr, serverOpts...).Handler()
	mux.Handle(path, h)

	return bus.NewH2CServer(addr, mux), mgr
}
