package web

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func resolveTargetTenant(caller Caller, requested string) (string, error) {
	req := strings.TrimSpace(requested)
	if req != "" {
		if err := bus.ValidateTenantID(req); err != nil {
			return "", &rpc.StatusError{Status: http.StatusBadRequest, Message: "invalid tenantID"}
		}
	}
	if !caller.AllTenants {
		if req != "" && req != caller.TenantID {
			return "", &rpc.StatusError{Status: http.StatusForbidden, Message: "forbidden: tenant mismatch"}
		}
		return caller.TenantID, nil
	}
	return cmp.Or(req, "default"), nil
}

func (s *Server) rememberTenant(agentID, tenantID string) {
	if agentID == "" || tenantID == "" {
		return
	}
	s.mu.Lock()
	s.agentTenants[agentID] = tenantID
	s.mu.Unlock()
}

func (s *Server) forgetTenant(agentID string) {
	s.mu.Lock()
	delete(s.agentTenants, agentID)
	s.mu.Unlock()
}

func (s *Server) activeTenantsForCaller(caller Caller) []string {
	active := s.buses.Tenants()
	if caller.AllTenants {
		return active
	}
	if caller.TenantID != "" && slices.Contains(active, caller.TenantID) {
		return []string{caller.TenantID}
	}
	return nil
}

func (s *Server) resolveTenant(ctx context.Context, caller Caller, agentID string) (string, error) {
	s.mu.RLock()
	tid, ok := s.agentTenants[agentID]
	s.mu.RUnlock()
	if ok {
		if !caller.AllTenants && tid != caller.TenantID {
			return "", &rpc.StatusError{Status: http.StatusNotFound, Message: "unknown agent " + agentID}
		}
		return tid, nil
	}
	candidates := s.activeTenantsForCaller(caller)
	if len(candidates) == 0 {
		return "", &rpc.StatusError{Status: http.StatusNotFound, Message: "unknown agent " + agentID}
	}
	probeCtx, cancel := context.WithTimeout(ctx, defaultTenantProbeTimeout)
	defer cancel()

	type hit struct{ tenant string }
	found := make(chan hit, len(candidates))
	errs := make([]error, len(candidates))
	var wg sync.WaitGroup
	for i, candidate := range candidates {
		wg.Add(1)
		go func(idx int, cand string) {
			defer wg.Done()
			detail, err := rpc.Call[webproto.SessionGetRequest, webproto.SessionDetail](
				probeCtx, s.buses.Bus(cand), rpc.EventSessionGet, webproto.SessionGetRequest{ID: agentID},
			)
			if err == nil {
				found <- hit{tenant: detail.TenantID}
				cancel()
				return
			}
			errs[idx] = err
		}(i, candidate)
	}
	go func() {
		wg.Wait()
		close(found)
	}()
	if h, ok := <-found; ok {
		s.rememberTenant(agentID, h.tenant)
		return h.tenant, nil
	}
	for _, err := range errs {
		if err == nil {
			continue
		}
		var se *rpc.StatusError
		if !errors.As(err, &se) || se.Status != http.StatusNotFound {
			return "", err
		}
	}
	return "", &rpc.StatusError{Status: http.StatusNotFound, Message: "unknown agent " + agentID}
}

func (s *Server) collectAgents(ctx context.Context, caller Caller) ([]webproto.SessionSummary, error) {
	tenants := s.activeTenantsForCaller(caller)
	if len(tenants) == 0 {
		return []webproto.SessionSummary{}, nil
	}
	sort.Strings(tenants)
	slots := make([][]webproto.SessionSummary, len(tenants))
	errs := make([]error, len(tenants))
	var wg sync.WaitGroup
	for i, tid := range tenants {
		wg.Add(1)
		go func(idx int, tenantID string) {
			defer wg.Done()
			probeCtx, cancel := withDefaultTimeout(ctx, 5*time.Second)
			defer cancel()
			items, err := rpc.Call[webproto.SessionListRequest, []webproto.SessionSummary](
				probeCtx, s.buses.Bus(tenantID), rpc.EventSessionList, webproto.SessionListRequest{},
			)
			if err != nil {
				logs.FromContext(ctx).Warn("web: list agents failed for tenant",
					zap.String("tenant", tenantID),
					zap.Error(err),
				)
				errs[idx] = err
				return
			}
			slots[idx] = items
		}(i, tid)
	}
	wg.Wait()

	var (
		failed   int
		firstErr error
	)
	for _, err := range errs {
		if err != nil {
			failed++
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if failed == len(tenants) {
		return nil, firstErr
	}

	out := make([]webproto.SessionSummary, 0)
	for _, items := range slots {
		for _, item := range items {
			s.rememberTenant(item.ID, item.TenantID)
		}
		out = append(out, items...)
	}
	return out, nil
}

func (s *Server) fetchCapabilities(ctx context.Context, caller Caller, requestedTenant string) (webproto.CapabilitiesReply, error) {
	target, err := resolveTargetTenant(caller, requestedTenant)
	if err != nil {
		return webproto.CapabilitiesReply{}, err
	}
	callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return rpc.Call[webproto.CapabilitiesRequest, webproto.CapabilitiesReply](
		callCtx, s.buses.Bus(target), rpc.EventCapabilities, webproto.CapabilitiesRequest{TenantID: target},
	)
}

func (s *Server) loadCapabilities(c *gin.Context, writeErr func(*gin.Context, int, string)) (webproto.CapabilitiesReply, bool) {
	tenantID := strings.TrimSpace(c.Query("tenantID"))
	caps, err := s.fetchCapabilities(c.Request.Context(), callerFromContext(c), tenantID)
	if err != nil {
		writeStatusError(c, err, writeErr)
		return webproto.CapabilitiesReply{}, false
	}
	return caps, true
}
