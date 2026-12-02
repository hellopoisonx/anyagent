package main

import (
	"context"
	"fmt"

	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/checkpoint"
	"anyagent/pkg/checkpoint/nodeagent"
	"anyagent/pkg/resource/builtin"
	"anyagent/pkg/sandbox"
	"anyagent/pkg/worker"
)

type runtimeWiring struct {
	ckptSvc   *checkpoint.Service
	sbxMgr    *sandbox.Manager
	workerMgr *worker.Manager
}

func (w *runtimeWiring) Close() {
	if w.workerMgr != nil {
		_ = w.workerMgr.Close()
	}
	if w.ckptSvc != nil {
		_ = w.ckptSvc.Close()
	}
	if w.sbxMgr != nil {
		_ = w.sbxMgr.Close()
	}
}

func initRuntime(cfg appConfig, buses *bus.Manager, log *zap.Logger) (*runtimeWiring, error) {
	var k8sClient *sandbox.K8sClient
	if cfg.sandboxMode == "k8s" {
		extraEnv := otelWorkerEnv()
		if cfg.busAuthToken != "" {
			extraEnv = append(extraEnv, sandbox.EnvVar{Name: "ANYAGENT_BUS_AUTH_TOKEN", Value: cfg.busAuthToken})
		}
		var err error
		k8sClient, err = sandbox.NewK8sClient(sandbox.K8sConfig{
			APIServer:        cfg.k8sAPIServer,
			Namespace:        cfg.k8sNamespace,
			WorkerImage:      cfg.workerImage,
			RuntimeClassName: cfg.runtimeClass,
			WarmPoolName:     cfg.k8sWarmPool,
			ExtraEnv:         extraEnv,
		})
		if err != nil {
			return nil, fmt.Errorf("init k8s sandbox client: %w", err)
		}
	}

	ckptSvc, err := initCheckpointService(cfg, k8sClient, buses, log)
	if err != nil {
		return nil, err
	}

	sbxMgr, workerMgr, err := initSandboxMode(cfg, k8sClient, ckptSvc, buses, log)
	if err != nil {
		if ckptSvc != nil {
			_ = ckptSvc.Close()
		}
		return nil, err
	}
	return &runtimeWiring{ckptSvc: ckptSvc, sbxMgr: sbxMgr, workerMgr: workerMgr}, nil
}

func initCheckpointService(cfg appConfig, k8sClient *sandbox.K8sClient, buses *bus.Manager, log *zap.Logger) (*checkpoint.Service, error) {
	if cfg.seaweedFilerURL == "" {
		return nil, nil
	}
	if cfg.sandboxMode == "k8s" {
		nodeClient, err := nodeagent.NewClient(nodeagent.ClientConfig{
			EndpointResolver: func(ctx context.Context, nodeName string) (string, error) {
				return k8sClient.ResolveNodeAgentEndpoint(ctx, nodeName, cfg.nodeAgentPort)
			},
			AuthToken: cfg.nodeAgentToken,
		})
		if err != nil {
			return nil, fmt.Errorf("init checkpoint node client: %w", err)
		}
		svc, err := checkpoint.NewService(checkpoint.Options{
			Backend: nodeClient,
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
			return nil, fmt.Errorf("init checkpoint service: %w", err)
		}
		svc.AttachManager(buses)
		log.Info("node-agent gVisor -> SeaweedFS checkpointing enabled",
			zap.Int("nodeAgentPort", cfg.nodeAgentPort), zap.String("filer", cfg.seaweedFilerURL))
		return svc, nil
	}

	var rootArgs []string
	if cfg.runscRoot != "" {
		rootArgs = append(rootArgs, "--root="+cfg.runscRoot)
	}
	runscCfg := checkpoint.RunscConfig{
		Binary:          cfg.runscBin,
		RootArgs:        rootArgs,
		BundleRoot:      cfg.bundleRoot,
		ReplaceExisting: cfg.bundleRoot != "",
	}
	seaweedStore, err := checkpoint.NewSeaweedStore(checkpoint.SeaweedConfig{
		FilerURL: cfg.seaweedFilerURL,
		Prefix:   cfg.seaweedPrefix,
	})
	if err != nil {
		return nil, fmt.Errorf("init seaweedfs store: %w", err)
	}
	localBackend, err := checkpoint.NewLocalBackend(checkpoint.LocalBackendConfig{
		Dumper:     checkpoint.NewRunscDumper(runscCfg),
		Restorer:   checkpoint.NewRunscRestorer(runscCfg),
		Store:      seaweedStore,
		BundleRoot: cfg.bundleRoot,
	})
	if err != nil {
		return nil, fmt.Errorf("init local checkpoint backend: %w", err)
	}
	svc, err := checkpoint.NewService(checkpoint.Options{
		Backend: localBackend,
		TargetResolver: func(_ context.Context, tenantID, agentID string) (checkpoint.Target, error) {
			if cfg.containerID == "" {
				return checkpoint.Target{}, fmt.Errorf("no container resolver available for tenant %q", tenantID)
			}
			return checkpoint.Target{
				TenantID:      tenantID,
				AgentID:       agentID,
				ContainerID:   cfg.containerID,
				WorkspacePath: cfg.workspace,
			}, nil
		},
	})
	if err != nil {
		return nil, fmt.Errorf("init checkpoint service: %w", err)
	}
	svc.AttachManager(buses)
	log.Info("local gVisor -> SeaweedFS checkpointing enabled", zap.String("filer", cfg.seaweedFilerURL))
	return svc, nil
}

func initSandboxMode(cfg appConfig, k8sClient *sandbox.K8sClient, ckptSvc *checkpoint.Service, buses *bus.Manager, log *zap.Logger) (*sandbox.Manager, *worker.Manager, error) {
	switch cfg.sandboxMode {
	case "k8s":
		var restorer sandbox.Restorer
		if ckptSvc != nil {
			restorer = newCheckpointRestorer(k8sClient, ckptSvc, cfg.restoreStrategy == "shim")
		}
		var dialOpts []bus.ClientOption
		if cfg.busAuthToken != "" {
			dialOpts = append(dialOpts, bus.WithClientAuthToken(cfg.busAuthToken))
		}
		sbxMgr, err := sandbox.NewManager(sandbox.Options{
			K8s:         k8sClient,
			Restorer:    restorer,
			DialOptions: dialOpts,
		})
		if err != nil {
			return nil, nil, fmt.Errorf("init sandbox manager: %w", err)
		}
		sbxMgr.AttachManager(buses)
		log.Info("k8s agent-sandbox manager enabled",
			zap.String("runtimeClass", cfg.runtimeClass),
			zap.String("warmPool", cfg.k8sWarmPool),
			zap.String("restoreStrategy", cfg.restoreStrategy))
		return sbxMgr, nil, nil
	case "local":
		var workerOpts []worker.Option
		if cfg.workspace != "" {
			workerOpts = append(workerOpts, worker.WithWorkspaceRoot(cfg.workspace))
		}
		buses.OnTenant(func(tenantID string, b *bus.Bus) {
			if _, err := builtin.AttachMailbox(b); err != nil {
				log.Warn("attach agent mailbox", zap.String("tenant", tenantID), zap.Error(err))
			}
		})
		return nil, worker.AttachManager(buses, workerOpts...), nil
	case "none":
		return nil, nil, nil
	default:
		return nil, nil, fmt.Errorf("invalid sandbox mode %q", cfg.sandboxMode)
	}
}

type checkpointRestorer struct {
	k8s     *sandbox.K8sClient
	ckpt    *checkpoint.Service
	useShim bool
}

func newCheckpointRestorer(k8s *sandbox.K8sClient, ckpt *checkpoint.Service, useShim bool) *checkpointRestorer {
	return &checkpointRestorer{
		k8s:     k8s,
		ckpt:    ckpt,
		useShim: useShim,
	}
}

func (r *checkpointRestorer) Prepare(ctx context.Context, tenantID, deadNode string, nextGen uint64) (*sandbox.RestoreSpec, func(context.Context, sandbox.RestoreTarget), error) {
	if !r.useShim {
		return nil, nil, nil
	}
	targetNode, err := r.k8s.SelectReadyNode(ctx, deadNode)
	if err != nil {
		return nil, nil, err
	}
	staged, found, err := r.ckpt.StageTarget(ctx, checkpoint.Target{
		TenantID: tenantID,
		NodeName: targetNode,
	}, nextGen)
	if err != nil || !found {
		return nil, nil, err
	}
	finalize := func(finCtx context.Context, target sandbox.RestoreTarget) {
		r.ckpt.PublishRestored(finCtx, target.TenantID, staged.AgentID, staged.ToRestored(target.ContainerID))
	}
	return &sandbox.RestoreSpec{
		NodeName:          targetNode,
		HostImagePath:     staged.MemoryDir,
		WorkspaceHostPath: staged.WorkspaceDir,
	}, finalize, nil
}

func (r *checkpointRestorer) Restore(ctx context.Context, target sandbox.RestoreTarget) error {
	_, _, err := r.ckpt.RestoreTarget(ctx, checkpoint.Target{
		TenantID:    target.TenantID,
		NodeName:    target.NodeName,
		PodName:     target.PodName,
		PodUID:      target.PodUID,
		ContainerID: target.ContainerID,
	})
	return err
}
