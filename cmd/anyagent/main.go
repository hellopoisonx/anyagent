package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	_ "anyagent/pkg/ai/adapter/deepseek"
	_ "anyagent/pkg/ai/adapter/openai"
	"anyagent/pkg/bus"
	"anyagent/pkg/config"
	"anyagent/pkg/logs"
	_ "anyagent/pkg/resource/builtin"
	"anyagent/pkg/telemetry/otelinit"
	_ "anyagent/pkg/tools/meta"
	"anyagent/pkg/web"
)

func main() {
	if os.Getenv(gin.EnvGinMode) == "" {
		gin.SetMode(gin.ReleaseMode)
	}
	log := logs.Init()

	shutdownTelemetry, telemetryEnabled, err := otelinit.Init(context.Background(), otelinit.Config{
		ServiceName: "anyagent",
	})
	if err != nil {
		log.Fatal("init telemetry", zap.Error(err))
	}
	if telemetryEnabled {
		log.Info("opentelemetry OTLP export enabled")
	}

	cfg, err := loadConfig()
	if err != nil {
		log.Fatal("load config", zap.Error(err))
	}

	var buses *bus.Manager
	if cfg.busRemote != "" {
		buses, err = bus.DialRemoteManager(context.Background(), cfg.busRemote, bus.WithClientAuthToken(cfg.busAuthToken))
		if err != nil {
			log.Fatal("bus remote manager", zap.Error(err))
		}
		log.Info("anyagent connected to remote gRPC bus", zap.String("target", cfg.busRemote))
	} else {
		buses = bus.NewManager()
	}

	rt, err := initRuntime(cfg, buses, log)
	if err != nil {
		log.Fatal("init runtime", zap.Error(err))
	}

	cfgMgr, err := config.NewManager(config.Options{
		Endpoints: cfg.etcdEndpoints,
		Prefix:    cfg.etcdPrefix,
		Interval:  cfg.etcdInterval,
		Logger:    log,
	})
	if err != nil {
		log.Fatal("config manager", zap.Error(err))
	}
	cfgMgr.AttachManager(buses)

	errCh := make(chan error, 2)
	var busHTTPSrv *http.Server
	if cfg.busListen != "" {
		busOpts, err := buildBusServerOptions(cfg.busAuthToken, cfg.busAllowInsecureAuth, cfg.busAllowCloseTenant)
		if err != nil {
			log.Fatal("init bus gRPC options", zap.Error(err))
		}
		if cfg.busAuthToken == "" && cfg.busAllowInsecureAuth {
			log.Warn("ANYAGENT_BUS_AUTH_TOKEN is empty and ANYAGENT_BUS_ALLOW_INSECURE_NO_AUTH is enabled; bus gRPC server requires only X-Anyagent-Tenant header")
		}
		ln, err := bus.Listen(cfg.busListen)
		if err != nil {
			log.Fatal("bus gRPC listen", zap.String("addr", cfg.busListen), zap.Error(err))
		}
		busHTTPSrv = bus.NewServer(buses, busOpts...).HTTPServer(cfg.busListen)
		go func() {
			if err := busHTTPSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
		log.Info("bus gRPC server listening", zap.String("addr", cfg.busListen))
	}

	webSrv := web.New(buses, cfg.webOptions()...)
	httpSrv := &http.Server{
		Addr:              cfg.addr,
		Handler:           webSrv.Routes(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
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
		log.Error("server error", zap.Error(err))
	case <-ctx.Done():
	}

	_ = webSrv.Close()
	httpShutdownCtx, httpCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := httpSrv.Shutdown(httpShutdownCtx); err != nil {
		log.Error("http shutdown", zap.Error(err))
	}
	httpCancel()

	_ = cfgMgr.Close()
	rt.Close()
	_ = buses.Close()
	if busHTTPSrv != nil {
		busCtx, busCancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := busHTTPSrv.Shutdown(busCtx); err != nil {
			log.Error("bus gRPC shutdown", zap.Error(err))
		}
		busCancel()
	}
	flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := shutdownTelemetry(flushCtx); err != nil {
		log.Error("telemetry shutdown", zap.Error(err))
	}
	flushCancel()
	_ = logs.Sync()
}
