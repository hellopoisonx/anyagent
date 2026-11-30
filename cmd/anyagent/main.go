// Command anyagent boots the agent HTTP control plane: a process-wide bus
// manager, an etcd-backed per-tenant config manager (pkg/config), optional
// Kubernetes agent-sandbox (gVisor runsc) orchestration + async SeaweedFS
// checkpointing, and the decoupled gin web surface (pkg/web).
//
// Environment:
//
//	ANYAGENT_ADDR                 listen address (default ":8080")
//	ANYAGENT_BUS_LISTEN           optional gRPC bus server listen address
//	ANYAGENT_BUS_ADDR             optional remote gRPC bus server address
//	ANYAGENT_SANDBOX_MODE         "local" (default without BUS_ADDR), "k8s", or "none"
//	ANYAGENT_K8S_API_SERVER       optional Kubernetes API server URL (defaults to in-cluster)
//	ANYAGENT_K8S_NAMESPACE        namespace for Sandbox CRs (default "anyagent")
//	ANYAGENT_WORKER_IMAGE         sandbox worker image (default "anyagent:latest")
//	ANYAGENT_RUNTIME_CLASS        sandbox Pod runtimeClassName (default "gvisor")
//	ANYAGENT_K8S_WARM_POOL        optional SandboxWarmPool name to claim pre-warmed pods from
//	ANYAGENT_SEAWEEDFS_FILER_URL  optional SeaweedFS Filer URL enabling async runsc checkpoints
//	ANYAGENT_SEAWEEDFS_PREFIX     checkpoint path prefix in SeaweedFS (default "/checkpoints")
//	ANYAGENT_RUNSC_BIN            runsc binary path (default "runsc")
//	ANYAGENT_RUNSC_ROOT           optional top-level runsc --root directory
//	ANYAGENT_CONTAINER_ID         fallback container ID for non-k8s checkpointing
//	ANYAGENT_ETCD_ENDPOINTS       comma-separated etcd endpoints (default "localhost:2379")
//	ANYAGENT_ETCD_PREFIX          etcd key prefix (default config.DefaultPrefix)
//	ANYAGENT_ETCD_INTERVAL        config watcher poll interval (default "5s")
package main

import (
	"context"
	"errors"
	"fmt"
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
	"anyagent/pkg/checkpoint"
	"anyagent/pkg/config"
	"anyagent/pkg/logs"
	_ "anyagent/pkg/resource/builtin"
	"anyagent/pkg/sandbox"
	_ "anyagent/pkg/tools/meta"
	"anyagent/pkg/web"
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

	defaultMode := "local"
	if busRemote != "" {
		defaultMode = "none"
	}
	sandboxMode := env("ANYAGENT_SANDBOX_MODE", defaultMode)

	var (
		k8sClient *sandbox.K8sClient
		ckptSvc   *checkpoint.Service
		sbxMgr    *sandbox.Manager
	)
	if sandboxMode == "k8s" {
		k8sClient, err = sandbox.NewK8sClient(sandbox.K8sConfig{
			APIServer:        env("ANYAGENT_K8S_API_SERVER", ""),
			Namespace:        env("ANYAGENT_K8S_NAMESPACE", "anyagent"),
			WorkerImage:      env("ANYAGENT_WORKER_IMAGE", "anyagent:latest"),
			RuntimeClassName: env("ANYAGENT_RUNTIME_CLASS", sandbox.GVisorRuntimeClass),
			WarmPoolName:     env("ANYAGENT_K8S_WARM_POOL", ""),
		})
		if err != nil {
			log.Fatal("init k8s sandbox client", zap.Error(err))
		}
	}

	if filerURL := env("ANYAGENT_SEAWEEDFS_FILER_URL", ""); filerURL != "" {
		if sandboxMode == "k8s" {
			nodePort, parseErr := strconv.Atoi(env("ANYAGENT_NODE_AGENT_PORT", "9091"))
			if parseErr != nil || nodePort <= 0 {
				log.Fatal("invalid ANYAGENT_NODE_AGENT_PORT", zap.Error(parseErr))
			}
			nodeClient, err := checkpoint.NewNodeClient(checkpoint.NodeClientConfig{
				EndpointResolver: func(ctx context.Context, nodeName string) (string, error) {
					return k8sClient.ResolveNodeAgentEndpoint(ctx, nodeName, nodePort)
				},
				AuthToken: env("ANYAGENT_NODE_AGENT_TOKEN", ""),
			})
			if err != nil {
				log.Fatal("init checkpoint node client", zap.Error(err))
			}
			ckptSvc, err = checkpoint.NewService(checkpoint.Options{
				NodeExecutor: nodeClient,
				TargetResolver: func(ctx context.Context, tenantID, agentID string) (checkpoint.Target, error) {
					snap, err := k8sClient.InspectSandbox(ctx, tenantID)
					if err != nil {
						return checkpoint.Target{}, err
					}
					if snap.ContainerID == "" || snap.NodeName == "" {
						return checkpoint.Target{}, fmt.Errorf("sandbox target incomplete for tenant %q (node=%q cid=%q)", tenantID, snap.NodeName, snap.ContainerID)
					}
					return checkpoint.Target{
						TenantID:    tenantID,
						AgentID:     agentID,
						ContainerID: snap.ContainerID,
						NodeName:    snap.NodeName,
						PodName:     snap.PodName,
						PodUID:      snap.PodUID,
					}, nil
				},
			})
			if err != nil {
				log.Fatal("init checkpoint service", zap.Error(err))
			}
			defer ckptSvc.Close()
			ckptSvc.AttachManager(buses)
			log.Info("node-agent gVisor -> SeaweedFS checkpointing enabled",
				zap.Int("nodeAgentPort", nodePort), zap.String("filer", filerURL))
		} else {
			var rootArgs []string
			if rootDir := env("ANYAGENT_RUNSC_ROOT", ""); rootDir != "" {
				rootArgs = append(rootArgs, "--root="+rootDir)
			}
			runscCfg := checkpoint.RunscConfig{
				Binary:          env("ANYAGENT_RUNSC_BIN", "runsc"),
				RootArgs:        rootArgs,
				BundleRoot:      env("ANYAGENT_RUNSC_BUNDLE_ROOT", ""),
				ReplaceExisting: env("ANYAGENT_RUNSC_BUNDLE_ROOT", "") != "",
			}
			dumper := checkpoint.NewRunscDumper(runscCfg)
			restorer := checkpoint.NewRunscRestorer(runscCfg)
			seaweedStore, err := checkpoint.NewSeaweedUploader(checkpoint.SeaweedConfig{
				FilerURL: filerURL,
				Prefix:   env("ANYAGENT_SEAWEEDFS_PREFIX", "/checkpoints"),
			})
			if err != nil {
				log.Fatal("init seaweedfs uploader", zap.Error(err))
			}
			ckptSvc, err = checkpoint.NewService(checkpoint.Options{
				Dumper:     dumper,
				Uploader:   seaweedStore,
				Downloader: seaweedStore,
				Restorer:   restorer,
				TargetResolver: func(_ context.Context, tenantID, agentID string) (checkpoint.Target, error) {
					cid := env("ANYAGENT_CONTAINER_ID", "")
					if cid == "" {
						return checkpoint.Target{}, fmt.Errorf("no container resolver available for tenant %q", tenantID)
					}
					return checkpoint.Target{
						TenantID:      tenantID,
						AgentID:       agentID,
						ContainerID:   cid,
						WorkspacePath: env("ANYAGENT_WORKSPACE", ""),
					}, nil
				},
			})
			if err != nil {
				log.Fatal("init checkpoint service", zap.Error(err))
			}
			defer ckptSvc.Close()
			ckptSvc.AttachManager(buses)
			log.Info("local gVisor -> SeaweedFS checkpointing enabled", zap.String("filer", filerURL))
		}
	}

	switch sandboxMode {
	case "k8s":
		warmPool := env("ANYAGENT_K8S_WARM_POOL", "")
		defaultStrategy := "shim"
		if warmPool != "" {
			defaultStrategy = "node-agent"
		}
		strategy := env("ANYAGENT_RESTORE_STRATEGY", defaultStrategy)
		var (
			prepareHook sandbox.PrepareRestoreHook
			restoreHook sandbox.RestoreHook
		)
		if ckptSvc != nil {
			if strategy == "shim" && warmPool == "" {
				prepareHook = func(ctx context.Context, tenantID, deadNode string, nextGen uint64) (*sandbox.RestoreSpec, func(sandbox.RestoreTarget), error) {
					targetNode, err := k8sClient.SelectReadyNode(ctx, deadNode)
					if err != nil {
						return nil, nil, err
					}
					staged, found, err := ckptSvc.StageTarget(ctx, checkpoint.Target{
						TenantID: tenantID,
						NodeName: targetNode,
					}, nextGen)
					if err != nil || !found {
						return nil, nil, err
					}
					return &sandbox.RestoreSpec{
						NodeName:          targetNode,
						HostImagePath:     staged.MemoryDir,
						WorkspaceHostPath: staged.WorkspaceDir,
					}, func(rt sandbox.RestoreTarget) {
						ckptSvc.PublishRestored(tenantID, staged.AgentID, checkpoint.Restored{
							CheckpointID: staged.CheckpointID,
							AgentID:      staged.AgentID,
							OpType:       staged.OpType,
							Head:         staged.Head,
							HasWorkspace: staged.HasWorkspace,
							HasRootfs:    staged.HasRootfs,
							ContainerID:  rt.ContainerID,
							ImageKey:     staged.ImageKey,
							ImageURL:     staged.ImageURL,
							SizeBytes:    staged.SizeBytes,
							RestoredAt:   time.Now().UTC(),
						})
					}, nil
				}
			}
			restoreHook = func(ctx context.Context, target sandbox.RestoreTarget) error {
				_, _, err := ckptSvc.RestoreTarget(ctx, checkpoint.Target{
					TenantID:    target.TenantID,
					NodeName:    target.NodeName,
					PodName:     target.PodName,
					PodUID:      target.PodUID,
					ContainerID: target.ContainerID,
				})
				return err
			}
		}
		sbxMgr, err = sandbox.NewManager(sandbox.Options{
			K8s:            k8sClient,
			PrepareRestore: prepareHook,
			Restore:        restoreHook,
		})
		if err != nil {
			log.Fatal("init sandbox manager", zap.Error(err))
		}
		defer sbxMgr.Close()
		sbxMgr.AttachManager(buses)
		log.Info("k8s agent-sandbox manager enabled",
			zap.String("runtimeClass", env("ANYAGENT_RUNTIME_CLASS", sandbox.GVisorRuntimeClass)),
			zap.String("warmPool", warmPool),
			zap.String("restoreStrategy", strategy))
	case "local":
		worker.AttachManager(buses)
	case "none":
		buses.OnTenant(nil)
	default:
		log.Fatal("invalid ANYAGENT_SANDBOX_MODE (want local, k8s, or none)", zap.String("mode", sandboxMode))
	}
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
	if ckptSvc != nil {
		_ = ckptSvc.Close()
	}
	if sbxMgr != nil {
		_ = sbxMgr.Close()
	}
	_ = buses.Close()
	if busHTTPSrv != nil {
		if err := busHTTPSrv.Shutdown(shutdownCtx); err != nil {
			log.Error("bus gRPC shutdown", zap.Error(err))
		}
	}
}
