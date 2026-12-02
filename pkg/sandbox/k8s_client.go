package sandbox

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"anyagent/pkg/telemetry"
)

var (
	errK8sNotFound = errors.New("sandbox: k8s resource not found")
	errK8sConflict = errors.New("sandbox: k8s resource conflict")
)

type k8sStatusError struct {
	method string
	url    string
	status int
	body   string
}

func (e *k8sStatusError) Error() string {
	return fmt.Sprintf("sandbox: k8s %s %s: status %d: %s", e.method, e.url, e.status, e.body)
}

func (e *k8sStatusError) Unwrap() error {
	switch e.status {
	case http.StatusNotFound:
		return errK8sNotFound
	case http.StatusConflict:
		return errK8sConflict
	default:
		return nil
	}
}

type K8sConfig struct {
	APIServer        string
	Namespace        string
	BearerToken      string
	HTTPClient       *http.Client
	WorkerImage      string
	WorkerPort       int
	RuntimeClassName string
	ExtraEnv         []EnvVar
	PreferServiceDNS bool
	WarmPoolName     string
}

type K8sClient struct {
	cfg K8sConfig
}

// NewK8sClient initializes a Kubernetes API client from explicit config or
// in-cluster service account credentials.
func NewK8sClient(cfg K8sConfig) (*K8sClient, error) {
	cfg.APIServer = strings.TrimRight(strings.TrimSpace(cfg.APIServer), "/")
	if cfg.APIServer == "" {
		host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
		if host == "" || port == "" {
			return nil, errors.New("sandbox: APIServer is empty and not running in-cluster")
		}
		cfg.APIServer = "https://" + host + ":" + port
	}
	cfg.Namespace = strings.TrimSpace(cfg.Namespace)
	if cfg.Namespace == "" {
		if raw, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
			cfg.Namespace = strings.TrimSpace(string(raw))
		}
		if cfg.Namespace == "" {
			cfg.Namespace = "default"
		}
	}
	if cfg.BearerToken == "" {
		if raw, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token"); err == nil {
			cfg.BearerToken = strings.TrimSpace(string(raw))
		}
	}
	if cfg.HTTPClient == nil {
		var tr *http.Transport
		if dt, ok := http.DefaultTransport.(*http.Transport); ok {
			tr = dt.Clone()
		} else {
			tr = &http.Transport{}
		}
		if caPEM, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"); err == nil {
			pool := x509.NewCertPool()
			if pool.AppendCertsFromPEM(caPEM) {
				tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
			}
		}
		cfg.HTTPClient = &http.Client{Transport: tr, Timeout: 30 * time.Second}
	}
	if cfg.WorkerImage == "" {
		cfg.WorkerImage = "anyagent:latest"
	}
	if cfg.WorkerPort <= 0 {
		cfg.WorkerPort = 9090
	}
	if cfg.RuntimeClassName == "" {
		cfg.RuntimeClassName = GVisorRuntimeClass
	}
	cfg.ExtraEnv = append([]EnvVar(nil), cfg.ExtraEnv...)
	cfg.WarmPoolName = strings.TrimSpace(cfg.WarmPoolName)
	return &K8sClient{cfg: cfg}, nil
}

func (k *K8sClient) warmPoolEnabled() bool {
	return k.cfg.WarmPoolName != ""
}

func (k *K8sClient) sandboxesURL(name string) string {
	return k.namespacedURL(agentSandboxAPIVersion, "sandboxes", name)
}

func (k *K8sClient) sandboxClaimsURL(name string) string {
	return k.namespacedURL(agentSandboxExtensionsAPIVersion, "sandboxclaims", name)
}

func (k *K8sClient) namespacedURL(apiVersion, resource, name string) string {
	base := fmt.Sprintf("%s/apis/%s/namespaces/%s/%s",
		k.cfg.APIServer, apiVersion, url.PathEscape(k.cfg.Namespace), resource)
	if name == "" {
		return base
	}
	return base + "/" + url.PathEscape(name)
}

func (k *K8sClient) doJSON(ctx context.Context, method, targetURL string, in any, out any) error {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, targetURL, body)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if k.cfg.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+k.cfg.BearerToken)
	}
	telemetry.InjectHeaders(ctx, req.Header)
	resp, err := k.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &k8sStatusError{
			method: method,
			url:    targetURL,
			status: resp.StatusCode,
			body:   strings.TrimSpace(string(respBytes)),
		}
	}
	if out != nil && len(respBytes) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return err
		}
	}
	return nil
}

func getCR[T any](ctx context.Context, k *K8sClient, itemURL string) (T, bool, error) {
	var val, zero T
	if err := k.doJSON(ctx, http.MethodGet, itemURL, nil, &val); err != nil {
		if errors.Is(err, errK8sNotFound) {
			return zero, false, nil
		}
		return zero, false, err
	}
	return val, true, nil
}

func (k *K8sClient) getSandbox(ctx context.Context, tenantID string) (sandboxCR, bool, error) {
	return getCR[sandboxCR](ctx, k, k.sandboxesURL(SandboxName(tenantID)))
}

func (k *K8sClient) ensureSandbox(ctx context.Context, tenantID string, restore *RestoreSpec) (sandboxCR, error) {
	desired := k.buildSandbox(tenantID, restore)
	return ensureCR(ctx, k, k.sandboxesURL(""), k.sandboxesURL(desired.Metadata.Name), desired)
}

func (k *K8sClient) getSandboxClaim(ctx context.Context, tenantID string) (sandboxClaim, bool, error) {
	return getCR[sandboxClaim](ctx, k, k.sandboxClaimsURL(SandboxName(tenantID)))
}

func (k *K8sClient) ensureSandboxClaim(ctx context.Context, tenantID string) (sandboxClaim, error) {
	desired := k.buildSandboxClaim(tenantID)
	return ensureCR(ctx, k, k.sandboxClaimsURL(""), k.sandboxClaimsURL(desired.Metadata.Name), desired)
}

func ensureCR[T any](ctx context.Context, k *K8sClient, listURL, itemURL string, desired T) (T, error) {
	var zero, existing T
	if err := k.doJSON(ctx, http.MethodGet, itemURL, nil, &existing); err == nil {
		return existing, nil
	} else if !errors.Is(err, errK8sNotFound) {
		return zero, err
	}

	var created T
	err := k.doJSON(ctx, http.MethodPost, listURL, desired, &created)
	if err == nil {
		return created, nil
	}
	if !errors.Is(err, errK8sConflict) {
		return zero, err
	}

	var got T
	if getErr := k.doJSON(ctx, http.MethodGet, itemURL, nil, &got); getErr != nil {
		return zero, fmt.Errorf("sandbox: conflict creating %s and refetch failed: %w", itemURL, getErr)
	}
	return got, nil
}

func (k *K8sClient) endpointFor(sbx sandboxCR) (string, bool) {
	if !sbx.isReady() {
		return "", false
	}
	return k.endpointFromNet(sbx.Status.PodIPs, sbx.Status.ServiceFQDN)
}

func (k *K8sClient) endpointForClaim(claim sandboxClaim) (string, bool) {
	if !claim.isReady() {
		return "", false
	}
	return k.endpointFromNet(claim.Status.Sandbox.PodIPs, claim.Status.Sandbox.ServiceFQDN)
}

func (k *K8sClient) endpointFromNet(podIPs []string, serviceFQDN string) (string, bool) {
	portStr := strconv.Itoa(k.cfg.WorkerPort)
	if k.cfg.PreferServiceDNS && serviceFQDN != "" {
		return "http://" + joinHostPortIfMissing(serviceFQDN, portStr), true
	}
	if len(podIPs) > 0 && podIPs[0] != "" {
		return "http://" + joinHostPortIfMissing(podIPs[0], portStr), true
	}
	if serviceFQDN != "" {
		return "http://" + joinHostPortIfMissing(serviceFQDN, portStr), true
	}
	return "", false
}

func joinHostPortIfMissing(addr, defaultPort string) string {
	if _, _, err := net.SplitHostPort(addr); err == nil {
		return addr
	}
	return net.JoinHostPort(addr, defaultPort)
}

func pollUntil(ctx context.Context, interval time.Duration, check func() (bool, error)) error {
	if done, err := check(); err != nil || done {
		return err
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if done, err := check(); err != nil || done {
				return err
			}
		}
	}
}

func (k *K8sClient) waitReady(ctx context.Context, tenantID string, pollInterval time.Duration, restore *RestoreSpec) (string, error) {
	if k.warmPoolEnabled() && restore != nil {
		return "", errors.New("sandbox: pre-start RestoreSpec is not supported in warm-pool mode")
	}
	if pollInterval <= 0 {
		pollInterval = 200 * time.Millisecond
	}
	name := SandboxName(tenantID)
	var endpoint string
	err := pollUntil(ctx, pollInterval, func() (bool, error) {
		if k.warmPoolEnabled() {
			claim, err := k.ensureSandboxClaim(ctx, tenantID)
			if err != nil {
				return false, err
			}
			ep, ok := k.endpointForClaim(claim)
			endpoint = ep
			return ok, nil
		}
		sbx, err := k.ensureSandbox(ctx, tenantID, restore)
		if err != nil {
			return false, err
		}
		ep, ok := k.endpointFor(sbx)
		endpoint = ep
		return ok, nil
	})
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return "", fmt.Errorf("sandbox: wait ready for tenant %q (%s): %w", tenantID, name, err)
		}
		return "", err
	}
	return endpoint, nil
}

// deleteSandbox deletes the tenant's SandboxClaim (in warm pool mode) or direct
// Sandbox CR; a missing resource is a no-op.
func (k *K8sClient) deleteSandbox(ctx context.Context, tenantID string) error {
	target := k.sandboxesURL(SandboxName(tenantID))
	if k.warmPoolEnabled() {
		target = k.sandboxClaimsURL(SandboxName(tenantID))
	}
	if err := k.doJSON(ctx, http.MethodDelete, target, nil, nil); err != nil && !errors.Is(err, errK8sNotFound) {
		return err
	}
	return nil
}

// deleteAndWaitGone deletes the tenant's Sandbox or SandboxClaim and polls
// until the Kubernetes API reports NotFound so replacement provisioning starts clean.
func (k *K8sClient) deleteAndWaitGone(ctx context.Context, tenantID string, pollInterval time.Duration) error {
	if err := k.deleteSandbox(ctx, tenantID); err != nil {
		return err
	}
	if pollInterval <= 0 {
		pollInterval = 100 * time.Millisecond
	}
	return pollUntil(ctx, pollInterval, func() (bool, error) {
		if k.warmPoolEnabled() {
			_, ok, err := k.getSandboxClaim(ctx, tenantID)
			return !ok, err
		}
		_, ok, err := k.getSandbox(ctx, tenantID)
		return !ok, err
	})
}
