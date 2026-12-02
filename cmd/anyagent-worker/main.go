package main

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.uber.org/zap"

	_ "anyagent/pkg/ai/adapter/deepseek"
	_ "anyagent/pkg/ai/adapter/openai"
	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/resource/builtin"
	"anyagent/pkg/telemetry/otelinit"
	_ "anyagent/pkg/tools/meta"
	"anyagent/pkg/worker"
)

func main() {
	log := logs.Init()
	defer func() { _ = logs.Sync() }()

	tenantID := os.Getenv("ANYAGENT_TENANT_ID")
	shutdownTelemetry, telemetryEnabled, err := otelinit.Init(context.Background(), otelinit.Config{
		ServiceName: "anyagent-worker",
		TenantID:    tenantID,
	})
	if err != nil {
		log.Fatal("init telemetry", zap.Error(err))
	}
	if telemetryEnabled {
		log.Info("opentelemetry OTLP export enabled")
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTelemetry(flushCtx); err != nil {
			log.Error("telemetry shutdown", zap.Error(err))
		}
	}()

	var workerOpts []worker.Option
	if ws := strings.TrimSpace(os.Getenv("ANYAGENT_WORKSPACE")); ws != "" {
		workerOpts = append(workerOpts, worker.WithWorkspaceRoot(ws))
	}
	busAuthToken := strings.TrimSpace(os.Getenv("ANYAGENT_BUS_AUTH_TOKEN"))
	allowCloseTenant := false
	if raw := strings.TrimSpace(os.Getenv("ANYAGENT_BUS_ALLOW_CLOSE_TENANT")); raw != "" {
		var parseErr error
		allowCloseTenant, parseErr = strconv.ParseBool(raw)
		if parseErr != nil {
			log.Fatal("invalid ANYAGENT_BUS_ALLOW_CLOSE_TENANT", zap.String("value", raw), zap.Error(parseErr))
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if remote := os.Getenv("ANYAGENT_BUS_ADDR"); remote != "" {
		if tenantID == "" {
			log.Fatal("ANYAGENT_TENANT_ID is required when ANYAGENT_BUS_ADDR is set")
		}
		var dialOpts []bus.ClientOption
		if busAuthToken != "" {
			dialOpts = append(dialOpts, bus.WithClientAuthToken(busAuthToken))
		}
		tb, err := bus.DialTenant(ctx, remote, tenantID, dialOpts...)
		if err != nil {
			log.Fatal("dial control-plane bus", zap.String("target", remote), zap.String("tenant", tenantID), zap.Error(err))
		}
		defer tb.Close()
		if _, err := builtin.AttachMailbox(tb); err != nil {
			log.Warn("attach agent mailbox", zap.String("tenant", tenantID), zap.Error(err))
		}
		svc, err := worker.AttachTenant(tenantID, tb, workerOpts...)
		if err != nil {
			log.Fatal("attach tenant worker", zap.String("tenant", tenantID), zap.Error(err))
		}
		defer svc.Close()
		log.Info("anyagent-worker attached to remote bus", zap.String("tenant", tenantID), zap.String("target", remote))
		<-ctx.Done()
		return
	}

	var busServerOpts []bus.ServerOption
	if busAuthToken != "" {
		busServerOpts = append(busServerOpts, bus.WithServerAuthToken(busAuthToken))
	}
	if !allowCloseTenant {
		busServerOpts = append(busServerOpts, bus.WithDisableCloseTenant())
	}
	if len(busServerOpts) > 0 {
		workerOpts = append(workerOpts, worker.WithBusServerOptions(busServerOpts...))
	}

	addr := cmp.Or(os.Getenv("ANYAGENT_WORKER_LISTEN"), ":9090")
	ln, err := bus.Listen(addr)
	if err != nil {
		log.Fatal("worker listen", zap.String("addr", addr), zap.Error(err))
	}
	srv, mgr := worker.NewHTTPServer(addr, tenantID, workerOpts...)
	defer mgr.Close()
	mgr.OnTenant(func(tid string, b *bus.Bus) {
		if _, err := builtin.AttachMailbox(b); err != nil {
			log.Warn("attach agent mailbox", zap.String("tenant", tid), zap.Error(err))
		}
	})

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
