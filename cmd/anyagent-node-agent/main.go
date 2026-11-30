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

	"anyagent/pkg/checkpoint"
	"anyagent/pkg/logs"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	log := logs.Init()

	filerURL := env("ANYAGENT_SEAWEEDFS_FILER_URL", "")
	if filerURL == "" {
		log.Fatal("ANYAGENT_SEAWEEDFS_FILER_URL is required")
	}

	var rootArgs []string
	if rootDir := env("ANYAGENT_RUNSC_ROOT", "/run/containerd/runsc/k8s.io"); rootDir != "" {
		rootArgs = append(rootArgs, "--root="+rootDir)
	}
	bundleRoot := env("ANYAGENT_CONTAINERD_BUNDLE_ROOT", checkpoint.DefaultBundleRoot)
	runscCfg := checkpoint.RunscConfig{
		Binary:          env("ANYAGENT_RUNSC_BIN", "runsc"),
		RootArgs:        rootArgs,
		BundleRoot:      bundleRoot,
		ReplaceExisting: true,
	}

	store, err := checkpoint.NewSeaweedUploader(checkpoint.SeaweedConfig{
		FilerURL: filerURL,
		Prefix:   env("ANYAGENT_SEAWEEDFS_PREFIX", "/checkpoints"),
	})
	if err != nil {
		log.Fatal("init seaweedfs store", zap.Error(err))
	}

	agent, err := checkpoint.NewNodeAgent(checkpoint.NodeAgentConfig{
		Dumper:              checkpoint.NewRunscDumper(runscCfg),
		Restorer:            checkpoint.NewRunscRestorer(runscCfg),
		Uploader:            store,
		Downloader:          store,
		KubeletPodsDir:      env("ANYAGENT_KUBELET_PODS_DIR", checkpoint.DefaultKubeletPodsDir),
		BundleRoot:          bundleRoot,
		StageRoot:           env("ANYAGENT_RESTORE_STAGE_DIR", checkpoint.DefaultRestoreStageRoot),
		WorkspaceVolumeName: env("ANYAGENT_WORKSPACE_VOLUME", checkpoint.DefaultWorkspaceVolumeName),
		AuthToken:           env("ANYAGENT_NODE_AGENT_TOKEN", ""),
	})
	if err != nil {
		log.Fatal("init node agent", zap.Error(err))
	}

	srv := &http.Server{
		Addr:    env("ANYAGENT_NODE_AGENT_LISTEN", ":9091"),
		Handler: agent.Handler(),
	}
	errCh := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	log.Info("anyagent-node-agent listening", zap.String("addr", srv.Addr), zap.String("filer", filerURL))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	select {
	case err := <-errCh:
		log.Fatal("node-agent server error", zap.Error(err))
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("node-agent shutdown", zap.Error(err))
	}
}
