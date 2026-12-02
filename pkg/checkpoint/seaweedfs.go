package checkpoint

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"anyagent/pkg/telemetry"
)

type SeaweedConfig struct {
	FilerURL   string
	Prefix     string
	WorkDir    string
	HTTPClient *http.Client
}

// SeaweedStore uploads and downloads checkpoint tar.gz archives and manifests
// against a SeaweedFS Filer HTTP endpoint.
type SeaweedStore struct {
	baseURL string
	prefix  string
	workDir string
	client  *http.Client
}

var _ Store = (*SeaweedStore)(nil)

func NewSeaweedStore(cfg SeaweedConfig) (*SeaweedStore, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.FilerURL), "/")
	if base == "" {
		return nil, errors.New("checkpoint: SeaweedConfig.FilerURL is required")
	}
	if _, err := url.ParseRequestURI(base); err != nil {
		return nil, fmt.Errorf("checkpoint: invalid FilerURL %q: %w", base, err)
	}
	prefix := strings.Trim(strings.TrimSpace(cfg.Prefix), "/")
	if prefix == "" {
		prefix = "checkpoints"
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 5 * time.Minute}
	}
	return &SeaweedStore{
		baseURL: base,
		prefix:  prefix,
		workDir: cfg.WorkDir,
		client:  hc,
	}, nil
}

type countingReader struct {
	r io.Reader
	n atomic.Int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	k, err := c.r.Read(p)
	if k > 0 {
		c.n.Add(int64(k))
	}
	return k, err
}

func (s *SeaweedStore) UploadSections(ctx context.Context, meta UploadMeta, sections []TarSection) (Stored, error) {
	imageKey := fmt.Sprintf("%s/%s/%s/ckpt-%06d.tar.gz",
		s.prefix, url.PathEscape(meta.TenantID), url.PathEscape(meta.AgentID), meta.CheckpointID)
	imageURL := s.baseURL + "/" + imageKey

	pr, pw := io.Pipe()
	defer pr.Close()
	go func() {
		pw.CloseWithError(archiveSectionsTarGZ(ctx, pw, sections))
	}()

	cr := &countingReader{r: pr}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, imageURL, cr)
	if err != nil {
		return Stored{}, err
	}
	req.Header.Set("Content-Type", "application/gzip")
	telemetry.InjectHeaders(ctx, req.Header)

	resp, err := s.client.Do(req)
	if err != nil {
		return Stored{}, fmt.Errorf("checkpoint: upload to seaweedfs %s: %w", imageURL, err)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Stored{}, fmt.Errorf("checkpoint: seaweedfs PUT %s: status %d: %s",
			imageURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	now := time.Now().UTC()
	imgMeta := ImageMeta{
		CheckpointID: meta.CheckpointID,
		OpType:       meta.OpType,
		Head:         meta.Head,
		HasWorkspace: meta.HasWorkspace,
		HasRootfs:    meta.HasRootfs,
		ImageKey:     imageKey,
		ImageURL:     imageURL,
		SizeBytes:    cr.n.Load(),
	}
	stored := Stored{
		ImageMeta:   imgMeta,
		ContainerID: meta.ContainerID,
		CreatedAt:   now,
	}

	latestURL := fmt.Sprintf("%s/%s/%s/%s/latest.json",
		s.baseURL, s.prefix, url.PathEscape(meta.TenantID), url.PathEscape(meta.AgentID))
	rawManifest, err := json.Marshal(LatestManifest{
		ImageMeta:   imgMeta,
		TenantID:    meta.TenantID,
		AgentID:     meta.AgentID,
		ContainerID: meta.ContainerID,
		CreatedAt:   now,
	})
	if err != nil {
		return Stored{}, err
	}
	tenantLatestURL := fmt.Sprintf("%s/%s/%s/latest.json",
		s.baseURL, s.prefix, url.PathEscape(meta.TenantID))
	for _, dstURL := range []string{latestURL, tenantLatestURL} {
		if err := s.putJSON(ctx, dstURL, rawManifest); err != nil {
			return Stored{}, err
		}
	}
	return stored, nil
}

func (s *SeaweedStore) putJSON(ctx context.Context, dstURL string, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, dstURL, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	telemetry.InjectHeaders(ctx, req.Header)
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("checkpoint: seaweedfs PUT %s: %w", dstURL, err)
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("checkpoint: seaweedfs PUT %s: status %d: %s",
			dstURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// DownloadLatest fetches the latest checkpoint manifest for tenantID (and
// optionally agentID) from SeaweedFS Filer and extracts its tar.gz image into
// a fresh local directory, returning an idempotent cleanup function.
func (s *SeaweedStore) DownloadLatest(ctx context.Context, tenantID, agentID string) (LatestManifest, string, func(), error) {
	if strings.TrimSpace(tenantID) == "" {
		return LatestManifest{}, "", nil, errors.New("checkpoint: empty tenantID")
	}
	latestURL := fmt.Sprintf("%s/%s/%s/latest.json",
		s.baseURL, s.prefix, url.PathEscape(tenantID))
	if agentID != "" {
		latestURL = fmt.Sprintf("%s/%s/%s/%s/latest.json",
			s.baseURL, s.prefix, url.PathEscape(tenantID), url.PathEscape(agentID))
	}

	mReq, err := http.NewRequestWithContext(ctx, http.MethodGet, latestURL, nil)
	if err != nil {
		return LatestManifest{}, "", nil, err
	}
	telemetry.InjectHeaders(ctx, mReq.Header)
	mResp, err := s.client.Do(mReq)
	if err != nil {
		return LatestManifest{}, "", nil, fmt.Errorf("checkpoint: fetch manifest %s: %w", latestURL, err)
	}
	mBody, readErr := io.ReadAll(io.LimitReader(mResp.Body, 1<<20))
	mResp.Body.Close()
	if mResp.StatusCode == http.StatusNotFound {
		return LatestManifest{}, "", nil, ErrNotFound
	}
	if mResp.StatusCode < 200 || mResp.StatusCode >= 300 {
		return LatestManifest{}, "", nil, fmt.Errorf("checkpoint: fetch manifest %s: status %d: %s",
			latestURL, mResp.StatusCode, strings.TrimSpace(string(mBody)))
	}
	if readErr != nil {
		return LatestManifest{}, "", nil, fmt.Errorf("checkpoint: read manifest %s: %w", latestURL, readErr)
	}

	var manifest LatestManifest
	if err := json.Unmarshal(mBody, &manifest); err != nil {
		return LatestManifest{}, "", nil, fmt.Errorf("checkpoint: decode manifest %s: %w", latestURL, err)
	}

	imageURL := manifest.ImageURL
	if manifest.ImageKey != "" {
		imageURL = s.baseURL + "/" + strings.TrimLeft(manifest.ImageKey, "/")
	}
	if imageURL == "" {
		return LatestManifest{}, "", nil, fmt.Errorf("checkpoint: manifest %s has empty image URL/key", latestURL)
	}

	tmpRoot, err := os.MkdirTemp(s.workDir, "anyagent-restore-*")
	if err != nil {
		return LatestManifest{}, "", nil, fmt.Errorf("checkpoint: create restore temp dir: %w", err)
	}
	cleanup := func() { _ = os.RemoveAll(tmpRoot) }
	imageDir := filepath.Join(tmpRoot, "image")

	imgReq, err := http.NewRequestWithContext(ctx, http.MethodGet, imageURL, nil)
	if err != nil {
		cleanup()
		return LatestManifest{}, "", nil, err
	}
	telemetry.InjectHeaders(ctx, imgReq.Header)
	imgResp, err := s.client.Do(imgReq)
	if err != nil {
		cleanup()
		return LatestManifest{}, "", nil, fmt.Errorf("checkpoint: download image %s: %w", imageURL, err)
	}
	defer imgResp.Body.Close()
	if imgResp.StatusCode < 200 || imgResp.StatusCode >= 300 {
		errBody, _ := io.ReadAll(io.LimitReader(imgResp.Body, 4096))
		cleanup()
		return LatestManifest{}, "", nil, fmt.Errorf("checkpoint: download image %s: status %d: %s",
			imageURL, imgResp.StatusCode, strings.TrimSpace(string(errBody)))
	}
	if err := extractTarGZ(ctx, imgResp.Body, imageDir); err != nil {
		cleanup()
		return LatestManifest{}, "", nil, err
	}
	return manifest, imageDir, cleanup, nil
}
