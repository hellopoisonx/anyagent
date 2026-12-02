// Package nodeagent implements the per-node checkpoint/restore HTTP daemon
// (Server) and its remote checkpoint.Backend HTTP client (Client).
package nodeagent

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"go.uber.org/zap"

	"anyagent/pkg/authutil"
	"anyagent/pkg/checkpoint"
	"anyagent/pkg/logs"
	"anyagent/pkg/pathutil"
	"anyagent/pkg/telemetry"
)

const maxRequestBodyBytes = 1 << 20

type Config struct {
	checkpoint.LocalBackendConfig
	AuthToken           string
	AllowInsecureNoAuth bool
}

type Server struct {
	backend             *checkpoint.LocalBackend
	podsDir             string
	bundleRoot          string
	authToken           string
	allowInsecureNoAuth bool
}

func NewServer(cfg Config) (*Server, error) {
	if cfg.Restorer == nil {
		return nil, errors.New("nodeagent: Config.Restorer is required")
	}
	authToken := strings.TrimSpace(cfg.AuthToken)
	if authToken == "" && !cfg.AllowInsecureNoAuth {
		return nil, errors.New("nodeagent: Config.AuthToken is required (set AllowInsecureNoAuth for insecure dev mode)")
	}
	backend, err := checkpoint.NewLocalBackend(cfg.LocalBackendConfig)
	if err != nil {
		return nil, err
	}
	return &Server{
		backend:             backend,
		podsDir:             cmp.Or(cfg.KubeletPodsDir, checkpoint.DefaultKubeletPodsDir),
		bundleRoot:          cmp.Or(cfg.BundleRoot, checkpoint.DefaultBundleRoot),
		authToken:           authToken,
		allowInsecureNoAuth: cfg.AllowInsecureNoAuth,
	}, nil
}

type nodeCheckpointRequest struct {
	Target checkpoint.Target     `json:"target"`
	Meta   checkpoint.UploadMeta `json:"meta"`
}

type nodeRestoreRequest struct {
	Target checkpoint.Target `json:"target"`
}

type nodeRestoreResponse struct {
	Found    bool                `json:"found"`
	Restored checkpoint.Restored `json:"restored,omitempty"`
}

type nodeStageRequest struct {
	Target     checkpoint.Target `json:"target"`
	Generation uint64            `json:"generation"`
}

type nodeStageResponse struct {
	Found  bool                     `json:"found"`
	Staged checkpoint.StagedRestore `json:"staged,omitempty"`
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})
	mux.HandleFunc("POST /v1/checkpoint", s.withAuth(s.handleCheckpoint))
	mux.HandleFunc("POST /v1/restore", s.withAuth(s.handleRestore))
	mux.HandleFunc("POST /v1/stage", s.withAuth(s.handleStage))
	return mux
}

func (s *Server) withAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(telemetry.ExtractHeaders(r.Context(), r.Header))
		if s.authToken == "" {
			if !s.allowInsecureNoAuth {
				logs.Warn("nodeagent: unauthorized request",
					logs.TraceField(r.Context()),
					zap.String("method", r.Method),
					zap.String("path", r.URL.Path),
					zap.String("remote", r.RemoteAddr),
					zap.String("reason", "auth_not_configured"),
				)
				writeError(w, http.StatusServiceUnavailable, "node-agent auth not configured")
				return
			}
		} else {
			got, err := authutil.ParseBearer(r.Header.Get("Authorization"))
			if err != nil || !authutil.ConstantTimeEqual(got, s.authToken) {
				reason := "invalid_token"
				if err != nil {
					reason = "missing_bearer_token"
				}
				logs.Warn("nodeagent: unauthorized request",
					logs.TraceField(r.Context()),
					zap.String("method", r.Method),
					zap.String("path", r.URL.Path),
					zap.String("remote", r.RemoteAddr),
					zap.String("reason", reason),
				)
				writeError(w, http.StatusUnauthorized, "unauthorized")
				return
			}
		}
		next(w, r)
	}
}

func (s *Server) validateHTTPTarget(t checkpoint.Target) (checkpoint.Target, error) {
	if err := checkpoint.ValidateTargetSegments(t); err != nil {
		return checkpoint.Target{}, err
	}
	if t.WorkspacePath != "" {
		cleanWS, err := pathutil.ContainAny(t.WorkspacePath, s.podsDir)
		if err != nil {
			return checkpoint.Target{}, fmt.Errorf("nodeagent: workspacePath: %w", err)
		}
		t.WorkspacePath = cleanWS
	}
	if t.RootfsPath != "" {
		cleanRFS, err := pathutil.ContainAny(t.RootfsPath, s.bundleRoot)
		if err != nil {
			return checkpoint.Target{}, fmt.Errorf("nodeagent: rootfsPath: %w", err)
		}
		t.RootfsPath = cleanRFS
	}
	return t, nil
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	if err := json.NewDecoder(r.Body).Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return false
		}
		writeError(w, http.StatusBadRequest, "decode request: "+err.Error())
		return false
	}
	return true
}

func (s *Server) validateRequestTarget(w http.ResponseWriter, raw checkpoint.Target, requireContainer bool) (checkpoint.Target, bool) {
	if strings.TrimSpace(raw.TenantID) == "" || (requireContainer && strings.TrimSpace(raw.ContainerID) == "") {
		msg := "tenantID is required"
		if requireContainer {
			msg = "tenantID and containerID are required"
		}
		writeError(w, http.StatusBadRequest, msg)
		return checkpoint.Target{}, false
	}
	target, err := s.validateHTTPTarget(raw)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return checkpoint.Target{}, false
	}
	return target, true
}

func backendErrorStatus(err error) int {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	case errors.Is(err, pathutil.ErrInvalidPath),
		errors.Is(err, pathutil.ErrOutsideRoot),
		errors.Is(err, pathutil.ErrDanglingSymlink):
		return http.StatusBadRequest
	default:
		return http.StatusInternalServerError
	}
}

func (s *Server) handleCheckpoint(w http.ResponseWriter, r *http.Request) {
	var req nodeCheckpointRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Meta.TenantID != "" && req.Meta.TenantID != req.Target.TenantID {
		writeError(w, http.StatusBadRequest, "meta.tenantID must match target.tenantID")
		return
	}
	target, ok := s.validateRequestTarget(w, req.Target, true)
	if !ok {
		return
	}
	stored, err := s.backend.Checkpoint(r.Context(), target, req.Meta)
	if err != nil {
		logs.Error("nodeagent: checkpoint failed",
			logs.TraceField(r.Context()),
			zap.String("remote", r.RemoteAddr),
			zap.String("tenant", target.TenantID),
			zap.String("agent", target.AgentID),
			zap.String("container", target.ContainerID),
			zap.Uint64("checkpoint", req.Meta.CheckpointID),
			zap.Error(err),
		)
		writeError(w, backendErrorStatus(err), err.Error())
		return
	}
	logs.Info("nodeagent: checkpoint completed",
		logs.TraceField(r.Context()),
		zap.String("remote", r.RemoteAddr),
		zap.String("tenant", target.TenantID),
		zap.String("agent", target.AgentID),
		zap.String("container", target.ContainerID),
		zap.Uint64("checkpoint", stored.CheckpointID),
		zap.Int64("size_bytes", stored.SizeBytes),
		zap.Bool("has_workspace", stored.HasWorkspace),
		zap.Bool("has_rootfs", stored.HasRootfs),
	)
	writeJSON(w, http.StatusOK, stored)
}

func (s *Server) handleRestore(w http.ResponseWriter, r *http.Request) {
	var req nodeRestoreRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	target, ok := s.validateRequestTarget(w, req.Target, true)
	if !ok {
		return
	}
	restored, found, err := s.backend.Restore(r.Context(), target)
	if err != nil {
		logs.Error("nodeagent: restore failed",
			logs.TraceField(r.Context()),
			zap.String("remote", r.RemoteAddr),
			zap.String("tenant", target.TenantID),
			zap.String("agent", target.AgentID),
			zap.String("container", target.ContainerID),
			zap.Error(err),
		)
		writeError(w, backendErrorStatus(err), err.Error())
		return
	}
	logs.Info("nodeagent: restore completed",
		logs.TraceField(r.Context()),
		zap.String("remote", r.RemoteAddr),
		zap.String("tenant", target.TenantID),
		zap.String("agent", target.AgentID),
		zap.String("container", target.ContainerID),
		zap.Bool("found", found),
		zap.Uint64("checkpoint", restored.CheckpointID),
		zap.Bool("has_workspace", restored.HasWorkspace),
		zap.Bool("has_rootfs", restored.HasRootfs),
	)
	writeJSON(w, http.StatusOK, nodeRestoreResponse{Found: found, Restored: restored})
}

func (s *Server) handleStage(w http.ResponseWriter, r *http.Request) {
	var req nodeStageRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	target, ok := s.validateRequestTarget(w, req.Target, false)
	if !ok {
		return
	}
	staged, found, err := s.backend.Stage(r.Context(), target, req.Generation)
	if err != nil {
		logs.Error("nodeagent: stage failed",
			logs.TraceField(r.Context()),
			zap.String("remote", r.RemoteAddr),
			zap.String("tenant", target.TenantID),
			zap.String("agent", target.AgentID),
			zap.Uint64("generation", req.Generation),
			zap.Error(err),
		)
		writeError(w, backendErrorStatus(err), err.Error())
		return
	}
	logs.Info("nodeagent: stage completed",
		logs.TraceField(r.Context()),
		zap.String("remote", r.RemoteAddr),
		zap.String("tenant", target.TenantID),
		zap.String("agent", target.AgentID),
		zap.Uint64("generation", req.Generation),
		zap.Bool("found", found),
		zap.Uint64("checkpoint", staged.CheckpointID),
		zap.Bool("has_workspace", staged.HasWorkspace),
		zap.Bool("has_rootfs", staged.HasRootfs),
	)
	writeJSON(w, http.StatusOK, nodeStageResponse{Found: found, Staged: staged})
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

type EndpointResolver func(ctx context.Context, nodeName string) (string, error)

type ClientConfig struct {
	EndpointResolver EndpointResolver
	AuthToken        string
	HTTPClient       *http.Client
}

// Client is a remote HTTP checkpoint.Backend talking to per-node nodeagent.Server daemons.
type Client struct {
	resolveEndpoint EndpointResolver
	authToken       string
	client          *http.Client
}

var _ checkpoint.Backend = (*Client)(nil)

func NewClient(cfg ClientConfig) (*Client, error) {
	if cfg.EndpointResolver == nil {
		return nil, errors.New("nodeagent: ClientConfig.EndpointResolver is required")
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 5 * time.Minute}
	}
	return &Client{
		resolveEndpoint: cfg.EndpointResolver,
		authToken:       strings.TrimSpace(cfg.AuthToken),
		client:          hc,
	}, nil
}

func (c *Client) endpointFor(ctx context.Context, target checkpoint.Target) (string, error) {
	if target.NodeAddr != "" {
		return strings.TrimRight(target.NodeAddr, "/"), nil
	}
	if target.NodeName == "" {
		return "", errors.New("nodeagent: target.NodeName or target.NodeAddr is required")
	}
	ep, err := c.resolveEndpoint(ctx, target.NodeName)
	if err != nil {
		return "", err
	}
	return strings.TrimRight(ep, "/"), nil
}

func (c *Client) postJSON(ctx context.Context, target checkpoint.Target, path string, in, out any) error {
	base, err := c.endpointFor(ctx, target)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return fmt.Errorf("nodeagent: marshal POST %s%s request: %w", base, path, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("nodeagent: build POST %s%s request: %w", base, path, err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.authToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.authToken)
	}
	telemetry.InjectHeaders(ctx, req.Header)
	resp, err := c.client.Do(req)
	if err != nil {
		return fmt.Errorf("nodeagent: POST %s%s: %w", base, path, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return fmt.Errorf("nodeagent: read POST %s%s response: %w", base, path, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("nodeagent: POST %s%s: status %d: %s",
			base, path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if out != nil && len(body) > 0 {
		if err := json.Unmarshal(body, out); err != nil {
			return fmt.Errorf("nodeagent: decode POST %s%s response: %w", base, path, err)
		}
	}
	return nil
}

func (c *Client) Checkpoint(ctx context.Context, target checkpoint.Target, meta checkpoint.UploadMeta) (checkpoint.Stored, error) {
	var stored checkpoint.Stored
	err := c.postJSON(ctx, target, "/v1/checkpoint", nodeCheckpointRequest{Target: target, Meta: meta}, &stored)
	return stored, err
}

func (c *Client) Restore(ctx context.Context, target checkpoint.Target) (checkpoint.Restored, bool, error) {
	var resp nodeRestoreResponse
	if err := c.postJSON(ctx, target, "/v1/restore", nodeRestoreRequest{Target: target}, &resp); err != nil {
		return checkpoint.Restored{}, false, err
	}
	return resp.Restored, resp.Found, nil
}

func (c *Client) Stage(ctx context.Context, target checkpoint.Target, generation uint64) (checkpoint.StagedRestore, bool, error) {
	var resp nodeStageResponse
	if err := c.postJSON(ctx, target, "/v1/stage", nodeStageRequest{Target: target, Generation: generation}, &resp); err != nil {
		return checkpoint.StagedRestore{}, false, err
	}
	return resp.Staged, resp.Found, nil
}
