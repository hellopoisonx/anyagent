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

	"anyagent/pkg/checkpoint"
	"anyagent/pkg/checkpoint/nodeagent"
	"anyagent/pkg/logs"
	"anyagent/pkg/telemetry/otelinit"
)

type nodeAgentEnv struct {
	filerURL       string
	seaweedPrefix  string
	runscBin       string
	runscRoot      string
	bundleRoot     string
	kubeletPodsDir string
	stageRoot      string
	workspaceVol   string
	listenAddr     string
	authToken      string
	allowInsecure  bool
}

func loadNodeAgentEnv(getenv func(string) string) (nodeAgentEnv, error) {
	filerURL := strings.TrimSpace(getenv("ANYAGENT_SEAWEEDFS_FILER_URL"))
	if filerURL == "" {
		return nodeAgentEnv{}, errors.New("ANYAGENT_SEAWEEDFS_FILER_URL is required")
	}
	allowInsecure, err := parseOptionalBool(getenv("ANYAGENT_NODE_AGENT_ALLOW_INSECURE_NO_AUTH"))
	if err != nil {
		return nodeAgentEnv{}, errors.New("invalid ANYAGENT_NODE_AGENT_ALLOW_INSECURE_NO_AUTH: " + err.Error())
	}
	return nodeAgentEnv{
		filerURL:       filerURL,
		seaweedPrefix:  cmp.Or(getenv("ANYAGENT_SEAWEEDFS_PREFIX"), "/checkpoints"),
		runscBin:       cmp.Or(getenv("ANYAGENT_RUNSC_BIN"), "runsc"),
		runscRoot:      cmp.Or(getenv("ANYAGENT_RUNSC_ROOT"), "/run/containerd/runsc/k8s.io"),
		bundleRoot:     cmp.Or(getenv("ANYAGENT_CONTAINERD_BUNDLE_ROOT"), checkpoint.DefaultBundleRoot),
		kubeletPodsDir: cmp.Or(getenv("ANYAGENT_KUBELET_PODS_DIR"), checkpoint.DefaultKubeletPodsDir),
		stageRoot:      cmp.Or(getenv("ANYAGENT_RESTORE_STAGE_DIR"), checkpoint.DefaultRestoreStageRoot),
		workspaceVol:   cmp.Or(getenv("ANYAGENT_WORKSPACE_VOLUME"), checkpoint.DefaultWorkspaceVolumeName),
		listenAddr:     cmp.Or(getenv("ANYAGENT_NODE_AGENT_LISTEN"), ":9091"),
		authToken:      strings.TrimSpace(getenv("ANYAGENT_NODE_AGENT_TOKEN")),
		allowInsecure:  allowInsecure,
	}, nil
}

func parseOptionalBool(raw string) (bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return false, nil
	}
	return strconv.ParseBool(raw)
}

func buildNodeAgentServer(cfg nodeAgentEnv, log *zap.Logger) (*http.Server, error) {
	runscCfg := checkpoint.RunscConfig{
		Binary:          cfg.runscBin,
		RootArgs:        []string{"--root=" + cfg.runscRoot},
		BundleRoot:      cfg.bundleRoot,
		ReplaceExisting: true,
	}
	store, err := checkpoint.NewSeaweedStore(checkpoint.SeaweedConfig{
		FilerURL: cfg.filerURL,
		Prefix:   cfg.seaweedPrefix,
	})
	if err != nil {
		return nil, err
	}
	if cfg.authToken == "" && cfg.allowInsecure {
		log.Warn("nodeagent: running unauthenticated because ANYAGENT_NODE_AGENT_ALLOW_INSECURE_NO_AUTH is enabled")
	}
	agent, err := nodeagent.NewServer(nodeagent.Config{
		LocalBackendConfig: checkpoint.LocalBackendConfig{
			Dumper:              checkpoint.NewRunscDumper(runscCfg),
			Restorer:            checkpoint.NewRunscRestorer(runscCfg),
			Store:               store,
			KubeletPodsDir:      cfg.kubeletPodsDir,
			BundleRoot:          cfg.bundleRoot,
			StageRoot:           cfg.stageRoot,
			WorkspaceVolumeName: cfg.workspaceVol,
		},
		AuthToken:           cfg.authToken,
		AllowInsecureNoAuth: cfg.allowInsecure,
	})
	if err != nil {
		return nil, err
	}
	return &http.Server{
		Addr:              cfg.listenAddr,
		Handler:           agent.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}, nil
}

func main() {
	log := logs.Init()
	defer func() { _ = logs.Sync() }()

	shutdownTelemetry, enabled, err := otelinit.Init(context.Background(), otelinit.Config{
		ServiceName: "anyagent-node-agent",
	})
	if err != nil {
		log.Fatal("nodeagent: init telemetry", zap.Error(err))
	}
	if enabled {
		log.Info("nodeagent: opentelemetry OTLP export enabled")
	}
	defer func() {
		flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if flushErr := shutdownTelemetry(flushCtx); flushErr != nil {
			log.Error("nodeagent: telemetry shutdown", zap.Error(flushErr))
		}
	}()

	cfg, err := loadNodeAgentEnv(os.Getenv)
	if err != nil {
		log.Fatal("nodeagent: load config", zap.Error(err))
	}
	srv, err := buildNodeAgentServer(cfg, log)
	if err != nil {
		log.Fatal("nodeagent: init server", zap.Error(err))
	}

	errCh := make(chan error, 1)
	go func() {
		if serveErr := srv.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
		}
	}()
	log.Info("nodeagent: listening", zap.String("addr", srv.Addr), zap.String("filer", cfg.filerURL))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	select {
	case err := <-errCh:
		log.Fatal("nodeagent: server error", zap.Error(err))
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("nodeagent: shutdown", zap.Error(err))
	}
}
