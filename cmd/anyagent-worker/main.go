// Command anyagent-worker runs inside a tenant-isolated Kubernetes
// agent-sandbox Pod under gVisor (`runsc`). It hosts session loops and tool
// execution for a single tenant and exposes a tenant-pinned gRPC BusService
// (plus /healthz) or dials a control-plane gRPC bus.
//
// Environment:
//
//	ANYAGENT_TENANT_ID      tenant identifier (required for ANYAGENT_BUS_ADDR; optional in server mode for SandboxWarmPool)
//	ANYAGENT_WORKER_LISTEN  listen address for pinned gRPC bus + /healthz (default ":9090")
//	ANYAGENT_BUS_ADDR       optional control-plane gRPC bus target to dial instead of listening
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.uber.org/zap"

	_ "anyagent/pkg/ai/adapter/deepseek"
	_ "anyagent/pkg/ai/adapter/openai"
	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	_ "anyagent/pkg/resource/builtin"
	_ "anyagent/pkg/tools/meta"
	"anyagent/pkg/worker"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	log := logs.Init()

	tenantID := env("ANYAGENT_TENANT_ID", "")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if remote := env("ANYAGENT_BUS_ADDR", ""); remote != "" {
		if tenantID == "" {
			log.Fatal("ANYAGENT_TENANT_ID is required when ANYAGENT_BUS_ADDR is set")
		}
		tb, err := bus.DialTenant(ctx, remote, tenantID)
		if err != nil {
			log.Fatal("dial control-plane bus", zap.String("target", remote), zap.String("tenant", tenantID), zap.Error(err))
		}
		defer tb.Close()
		svc := worker.AttachTenant(tenantID, tb)
		defer svc.Close()
		log.Info("anyagent-worker attached to remote bus", zap.String("tenant", tenantID), zap.String("target", remote))
		<-ctx.Done()
		return
	}

	addr := env("ANYAGENT_WORKER_LISTEN", ":9090")
	ln, err := bus.Listen(addr)
	if err != nil {
		log.Fatal("worker listen", zap.String("addr", addr), zap.Error(err))
	}
	srv, mgr := worker.NewHTTPServer(addr, tenantID)
	defer mgr.Close()

	errCh := make(chan error, 1)
	go func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	log.Info("anyagent-worker listening", zap.String("tenant", tenantID), zap.String("addr", ln.Addr().String()))

	select {
	case err := <-errCh:
		log.Fatal("worker server error", zap.Error(err))
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}
