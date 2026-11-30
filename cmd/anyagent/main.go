// Command anyagent boots the agent HTTP server: a process-wide bus manager,
// an etcd-backed per-tenant config manager (pkg/config) and the gin web
// surface (pkg/web). Adapters and meta tools register via the blank imports
// below.
//
// Environment:
//
//	ANYAGENT_ADDR            listen address (default ":8080")
//	ANYAGENT_BUS_LISTEN      optional gRPC bus server listen address (e.g. ":9090" or "unix:///run/anyagent/bus.sock")
//	ANYAGENT_BUS_ADDR        optional remote gRPC bus server address (mutually exclusive with ANYAGENT_BUS_LISTEN)
//	ANYAGENT_ETCD_ENDPOINTS  comma-separated etcd endpoints (default "localhost:2379")
//	ANYAGENT_ETCD_PREFIX     etcd key prefix (default config.DefaultPrefix)
//	ANYAGENT_ETCD_INTERVAL   config watcher poll interval (default "5s")
package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.uber.org/zap"

	_ "anyagent/pkg/ai/adapter/deepseek" // register the deepseek adapter
	_ "anyagent/pkg/ai/adapter/openai"   // register the openai adapter
	"anyagent/pkg/bus"
	"anyagent/pkg/config"
	"anyagent/pkg/logs"
	_ "anyagent/pkg/resource/builtin"
	_ "anyagent/pkg/tools/meta" // register the real meta tools
	"anyagent/pkg/web"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	log := logs.Init()

	interval, err := time.ParseDuration(env("ANYAGENT_ETCD_INTERVAL", "5s"))
	if err != nil {
		log.Fatal("parse ANYAGENT_ETCD_INTERVAL", zap.Error(err))
	}

	busListen := env("ANYAGENT_BUS_LISTEN", "")
	busRemote := env("ANYAGENT_BUS_ADDR", "")
	if busListen != "" && busRemote != "" {
		log.Fatal("ANYAGENT_BUS_LISTEN and ANYAGENT_BUS_ADDR are mutually exclusive")
	}

	var buses *bus.Manager
	if busRemote != "" {
		buses, err = bus.DialRemoteManager(busRemote)
		if err != nil {
			log.Fatal("bus remote manager", zap.Error(err))
		}
		log.Info("anyagent connected to remote gRPC bus", zap.String("target", busRemote))
	} else {
		buses = bus.NewManager()
	}
	defer buses.Close()

	errCh := make(chan error, 2)
	var busHTTPSrv *http.Server
	if busListen != "" {
		ln, err := bus.Listen(busListen)
		if err != nil {
			log.Fatal("bus gRPC listen", zap.String("addr", busListen), zap.Error(err))
		}
		busHTTPSrv = bus.NewServer(buses).HTTPServer(busListen)
		go func() {
			if err := busHTTPSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
		log.Info("bus gRPC server listening", zap.String("addr", busListen))
	}

	// Per-tenant config over etcd; the etcd client is lazy, so construction
	// only validates options. Watchers are closed on shutdown.
	cfg, err := config.NewManager(config.Options{
		Endpoints: strings.Split(env("ANYAGENT_ETCD_ENDPOINTS", "localhost:2379"), ","),
		Prefix:    env("ANYAGENT_ETCD_PREFIX", config.DefaultPrefix),
		Interval:  interval,
		Logger:    log,
	}, buses)
	if err != nil {
		log.Fatal("config manager", zap.Error(err))
	}
	defer cfg.Close()

	httpSrv := &http.Server{
		Addr:    env("ANYAGENT_ADDR", ":8080"),
		Handler: web.New(buses).Routes(),
	}
	go func() {
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	log.Info("anyagent listening", zap.String("addr", httpSrv.Addr))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	select {
	case err := <-errCh:
		log.Fatal("server error", zap.Error(err))
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Error("http shutdown", zap.Error(err))
	}
	cfg.Close()
	_ = buses.Close()
	if busHTTPSrv != nil {
		if err := busHTTPSrv.Shutdown(shutdownCtx); err != nil {
			log.Error("bus gRPC shutdown", zap.Error(err))
		}
	}
}
