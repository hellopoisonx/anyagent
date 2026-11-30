package checkpoint

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"time"
)

const (
	DefaultKubeletPodsDir      = "/var/lib/kubelet/pods"
	DefaultBundleRoot          = "/run/containerd/io.containerd.runtime.v2.task/k8s.io"
	DefaultRestoreStageRoot    = "/var/lib/anyagent/restore"
	DefaultWorkspaceVolumeName = "workspace"
)

type NodeAgentConfig struct {
	Dumper              Dumper
	Restorer            Restorer
	Uploader            SectionUploader
	Downloader          Downloader
	KubeletPodsDir      string
	BundleRoot          string
	StageRoot           string
	WorkspaceVolumeName string
	AuthToken           string
}

type NodeAgent struct {
	dumper     Dumper
	restorer   Restorer
	uploader   SectionUploader
	downloader Downloader
	podsDir    string
	bundleRoot string
	stageRoot  string
	volName    string
	authToken  string
}

func NewNodeAgent(cfg NodeAgentConfig) (*NodeAgent, error) {
	if cfg.Dumper == nil {
		return nil, errors.New("checkpoint: NodeAgentConfig.Dumper is required")
	}
	if cfg.Restorer == nil {
		return nil, errors.New("checkpoint: NodeAgentConfig.Restorer is required")
	}
	if cfg.Uploader == nil {
		return nil, errors.New("checkpoint: NodeAgentConfig.Uploader is required")
	}
	if cfg.Downloader == nil {
		return nil, errors.New("checkpoint: NodeAgentConfig.Downloader is required")
	}
	podsDir := cfg.KubeletPodsDir
	if podsDir == "" {
		podsDir = DefaultKubeletPodsDir
	}
	bundleRoot := cfg.BundleRoot
	if bundleRoot == "" {
		bundleRoot = DefaultBundleRoot
	}
	stageRoot := cfg.StageRoot
	if stageRoot == "" {
		stageRoot = DefaultRestoreStageRoot
	}
	volName := cfg.WorkspaceVolumeName
	if volName == "" {
		volName = DefaultWorkspaceVolumeName
	}
	return &NodeAgent{
		dumper:     cfg.Dumper,
		restorer:   cfg.Restorer,
		uploader:   cfg.Uploader,
		downloader: cfg.Downloader,
		podsDir:    podsDir,
		bundleRoot: bundleRoot,
		stageRoot:  stageRoot,
		volName:    volName,
		authToken:  cfg.AuthToken,
	}, nil
}

type nodeCheckpointRequest struct {
	Target Target     `json:"target"`
	Meta   UploadMeta `json:"meta"`
}

type nodeRestoreRequest struct {
	Target Target `json:"target"`
}

type nodeRestoreResponse struct {
	Found    bool     `json:"found"`
	AgentID  string   `json:"agentID,omitempty"`
	Restored Restored `json:"restored,omitempty"`
}

type nodeStageRequest struct {
	Target     Target `json:"target"`
	Generation uint64 `json:"generation"`
}

type nodeStageResponse struct {
	Found  bool          `json:"found"`
	Staged StagedRestore `json:"staged,omitempty"`
}

func (a *NodeAgent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /v1/checkpoint", a.withAuth(a.handleCheckpoint))
	mux.HandleFunc("POST /v1/restore", a.withAuth(a.handleRestore))
	mux.HandleFunc("POST /v1/stage", a.withAuth(a.handleStage))
	return mux
}

func (a *NodeAgent) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if a.authToken != "" {
			want := "Bearer " + a.authToken
			got := r.Header.Get("Authorization")
			if subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
		}
		next(w, r)
	}
}

func (a *NodeAgent) resolveWorkspaceDir(t Target) string {
	if t.WorkspacePath != "" {
		return t.WorkspacePath
	}
	if t.PodUID == "" {
		return ""
	}
	vol := t.WorkspaceVolumeName
	if vol == "" {
		vol = a.volName
	}
	return filepath.Join(a.podsDir, t.PodUID, "volumes", "kubernetes.io~empty-dir", vol)
}

func (a *NodeAgent) resolveRootfsDir(t Target) string {
	if t.RootfsPath != "" {
		return t.RootfsPath
	}
	if a.bundleRoot == "" || t.ContainerID == "" {
		return ""
	}
	return DiscoverOverlayUpperDir(filepath.Join(a.bundleRoot, t.ContainerID, "rootfs"))
}

func (a *NodeAgent) handleCheckpoint(w http.ResponseWriter, r *http.Request) {
	var req nodeCheckpointRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, "decode request: "+err.Error(), http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.Target.ContainerID) == "" {
		http.Error(w, "containerID is required", http.StatusBadRequest)
		return
	}
	if req.Meta.TenantID == "" {
		req.Meta.TenantID = req.Target.TenantID
	}
	if req.Meta.AgentID == "" {
		req.Meta.AgentID = req.Target.AgentID
	}
	if req.Meta.ContainerID == "" {
		req.Meta.ContainerID = req.Target.ContainerID
	}

	memDir, cleanup, err := a.dumper.Dump(r.Context(), req.Target.ContainerID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer cleanup()

	sections := []TarSection{{Prefix: "memory", Dir: memDir}}
	if wsDir := existingDir(a.resolveWorkspaceDir(req.Target)); wsDir != "" {
		sections = append(sections, TarSection{Prefix: "workspace", Dir: wsDir})
		req.Meta.HasWorkspace = true
	}
	if rootfsDir := existingDir(a.resolveRootfsDir(req.Target)); rootfsDir != "" {
		sections = append(sections, TarSection{Prefix: "rootfs", Dir: rootfsDir})
		req.Meta.HasRootfs = true
	}

	stored, err := a.uploader.UploadSections(r.Context(), req.Meta, sections)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	writeJSON(w, http.StatusOK, stored)
}

func (a *NodeAgent) handleRestore(w http.ResponseWriter, r *http.Request) {
	var req nodeRestoreRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, "decode request: "+err.Error(), http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.Target.TenantID) == "" || strings.TrimSpace(req.Target.ContainerID) == "" {
		http.Error(w, "tenantID and containerID are required", http.StatusBadRequest)
		return
	}

	manifest, imageDir, cleanup, err := a.downloader.DownloadLatest(r.Context(), req.Target.TenantID, req.Target.AgentID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			writeJSON(w, http.StatusOK, nodeRestoreResponse{Found: false})
			return
		}
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer cleanup()

	if wsSrc := existingDir(filepath.Join(imageDir, "workspace")); wsSrc != "" {
		if wsDst := a.resolveWorkspaceDir(req.Target); wsDst != "" {
			if err := SyncDir(r.Context(), wsSrc, wsDst); err != nil {
				http.Error(w, fmt.Sprintf("restore workspace: %v", err), http.StatusInternalServerError)
				return
			}
		}
	}
	if rfsSrc := existingDir(filepath.Join(imageDir, "rootfs")); rfsSrc != "" {
		if rfsDst := a.resolveRootfsDir(req.Target); rfsDst != "" {
			if err := SyncDir(r.Context(), rfsSrc, rfsDst); err != nil {
				http.Error(w, fmt.Sprintf("restore rootfs: %v", err), http.StatusInternalServerError)
				return
			}
		}
	}
	if err := a.restorer.Restore(r.Context(), req.Target.ContainerID, imageDir); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	writeJSON(w, http.StatusOK, nodeRestoreResponse{
		Found: true,
		Restored: Restored{
			CheckpointID: manifest.CheckpointID,
			AgentID:      manifest.AgentID,
			OpType:       manifest.OpType,
			Head:         manifest.Head,
			HasWorkspace: manifest.HasWorkspace,
			HasRootfs:    manifest.HasRootfs,
			ContainerID:  req.Target.ContainerID,
			ImageKey:     manifest.ImageKey,
			ImageURL:     manifest.ImageURL,
			SizeBytes:    manifest.SizeBytes,
			RestoredAt:   time.Now().UTC(),
		},
	})
}

func (a *NodeAgent) handleStage(w http.ResponseWriter, r *http.Request) {
	var req nodeStageRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		http.Error(w, "decode request: "+err.Error(), http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(req.Target.TenantID) == "" {
		http.Error(w, "tenantID is required", http.StatusBadRequest)
		return
	}

	manifest, imageDir, cleanup, err := a.downloader.DownloadLatest(r.Context(), req.Target.TenantID, req.Target.AgentID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			writeJSON(w, http.StatusOK, nodeStageResponse{Found: false})
			return
		}
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer cleanup()

	stageDir := filepath.Join(a.stageRoot, safeStageKey(req.Target.TenantID), fmt.Sprintf("gen-%d", req.Generation))
	memDst := filepath.Join(stageDir, "memory")
	if err := SyncDir(r.Context(), resolveMemoryImageDir(imageDir), memDst); err != nil {
		http.Error(w, fmt.Sprintf("stage memory: %v", err), http.StatusInternalServerError)
		return
	}

	staged := StagedRestore{
		CheckpointID: manifest.CheckpointID,
		AgentID:      manifest.AgentID,
		OpType:       manifest.OpType,
		Head:         manifest.Head,
		HasWorkspace: manifest.HasWorkspace,
		HasRootfs:    manifest.HasRootfs,
		MemoryDir:    memDst,
		ImageKey:     manifest.ImageKey,
		ImageURL:     manifest.ImageURL,
		SizeBytes:    manifest.SizeBytes,
		StagedAt:     time.Now().UTC(),
	}
	if wsSrc := existingDir(filepath.Join(imageDir, "workspace")); wsSrc != "" {
		wsDst := filepath.Join(stageDir, "workspace")
		if err := SyncDir(r.Context(), wsSrc, wsDst); err != nil {
			http.Error(w, fmt.Sprintf("stage workspace: %v", err), http.StatusInternalServerError)
			return
		}
		staged.WorkspaceDir = wsDst
	}
	if rfsSrc := existingDir(filepath.Join(imageDir, "rootfs")); rfsSrc != "" {
		rfsDst := filepath.Join(stageDir, "rootfs")
		if err := SyncDir(r.Context(), rfsSrc, rfsDst); err != nil {
			http.Error(w, fmt.Sprintf("stage rootfs: %v", err), http.StatusInternalServerError)
			return
		}
		staged.RootfsDir = rfsDst
	}
	writeJSON(w, http.StatusOK, nodeStageResponse{Found: true, Staged: staged})
}

func safeStageKey(tenantID string) string {
	sum := sha256.Sum256([]byte(tenantID))
	return hex.EncodeToString(sum[:8])
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

type NodeEndpointResolver func(ctx context.Context, nodeName string) (string, error)

type NodeClientConfig struct {
	EndpointResolver NodeEndpointResolver
	AuthToken        string
	HTTPClient       *http.Client
}

type NodeClient struct {
	resolveEndpoint NodeEndpointResolver
	authToken       string
	client          *http.Client
}

func NewNodeClient(cfg NodeClientConfig) (*NodeClient, error) {
	if cfg.EndpointResolver == nil {
		return nil, errors.New("checkpoint: NodeClientConfig.EndpointResolver is required")
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 5 * time.Minute}
	}
	return &NodeClient{
		resolveEndpoint: cfg.EndpointResolver,
		authToken:       cfg.AuthToken,
		client:          hc,
	}, nil
}

func (c *NodeClient) endpointFor(ctx context.Context, target Target) (string, error) {
	if target.NodeAddr != "" {
		return strings.TrimRight(target.NodeAddr, "/"), nil
	}
	if target.NodeName == "" {
		return "", errors.New("checkpoint: target.NodeName or target.NodeAddr is required")
	}
	ep, err := c.resolveEndpoint(ctx, target.NodeName)
	if err != nil {
		return "", err
	}
	return strings.TrimRight(ep, "/"), nil
}

func (c *NodeClient) postJSON(ctx context.Context, target Target, path string, in, out any) error {
	base, err := c.endpointFor(ctx, target)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.authToken)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("checkpoint: node-agent POST %s%s: %w", base, path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("checkpoint: node-agent POST %s%s: status %d: %s",
			base, path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if out != nil && len(body) > 0 {
		return json.Unmarshal(body, out)
	}
	return nil
}

func (c *NodeClient) CheckpointNode(ctx context.Context, target Target, meta UploadMeta) (Stored, error) {
	var stored Stored
	err := c.postJSON(ctx, target, "/v1/checkpoint", nodeCheckpointRequest{Target: target, Meta: meta}, &stored)
	return stored, err
}

func (c *NodeClient) RestoreNode(ctx context.Context, target Target) (Restored, bool, error) {
	var resp nodeRestoreResponse
	if err := c.postJSON(ctx, target, "/v1/restore", nodeRestoreRequest{Target: target}, &resp); err != nil {
		return Restored{}, false, err
	}
	return resp.Restored, resp.Found, nil
}

func (c *NodeClient) StageNode(ctx context.Context, target Target, generation uint64) (StagedRestore, bool, error) {
	var resp nodeStageResponse
	if err := c.postJSON(ctx, target, "/v1/stage", nodeStageRequest{Target: target, Generation: generation}, &resp); err != nil {
		return StagedRestore{}, false, err
	}
	return resp.Staged, resp.Found, nil
}
