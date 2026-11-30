// Package sandbox provisions per-tenant Kubernetes agent-sandbox workloads
// running under gVisor (`runsc`) and bridges each tenant's control-plane bus
// to the isolated sandbox worker over Connect-Go gRPC.
package sandbox

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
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
)

const (
	// AgentSandboxAPIVersion is the upstream kubernetes-sigs/agent-sandbox API group/version.
	AgentSandboxAPIVersion = "agents.x-k8s.io/v1beta1"
	// AgentSandboxExtensionsAPIVersion is the upstream extensions API group/version for
	// SandboxTemplate, SandboxWarmPool, and SandboxClaim.
	AgentSandboxExtensionsAPIVersion = "extensions.agents.x-k8s.io/v1beta1"
	AgentSandboxKind                 = "Sandbox"
	SandboxClaimKind                 = "SandboxClaim"
	GVisorRuntimeClass               = "gvisor"
	LabelTenant                      = "anyagent.io/tenant"
	LabelSafeTenant                  = "sandbox.users.io/tenant"
	LabelGVisorNode                  = "sandbox.gvisor.dev/enabled"
	AnnotationRestoreHostImagePath   = "dev.gvisor.internal.restore.host-image-path"
	NodeAgentLabelSelector           = "app.kubernetes.io/name=anyagent-node-agent"
)

type ObjectMeta struct {
	Name              string            `json:"name,omitempty"`
	Namespace         string            `json:"namespace,omitempty"`
	UID               string            `json:"uid,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty"`
	DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
}

type PodMetadata struct {
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

type EnvVar struct {
	Name  string `json:"name"`
	Value string `json:"value,omitempty"`
}

type ContainerPort struct {
	Name          string `json:"name,omitempty"`
	ContainerPort int    `json:"containerPort"`
	Protocol      string `json:"protocol,omitempty"`
}

type HTTPGetAction struct {
	Path string `json:"path"`
	Port int    `json:"port"`
}

type Probe struct {
	HTTPGet       *HTTPGetAction `json:"httpGet,omitempty"`
	PeriodSeconds int            `json:"periodSeconds,omitempty"`
}

type VolumeMount struct {
	Name      string `json:"name"`
	MountPath string `json:"mountPath"`
}

type Container struct {
	Name           string          `json:"name"`
	Image          string          `json:"image"`
	Command        []string        `json:"command,omitempty"`
	Args           []string        `json:"args,omitempty"`
	Env            []EnvVar        `json:"env,omitempty"`
	Ports          []ContainerPort `json:"ports,omitempty"`
	ReadinessProbe *Probe          `json:"readinessProbe,omitempty"`
	VolumeMounts   []VolumeMount   `json:"volumeMounts,omitempty"`
}

type EmptyDirVolumeSource struct{}

type HostPathVolumeSource struct {
	Path string `json:"path"`
	Type string `json:"type,omitempty"`
}

type Volume struct {
	Name     string                `json:"name"`
	EmptyDir *EmptyDirVolumeSource `json:"emptyDir,omitempty"`
	HostPath *HostPathVolumeSource `json:"hostPath,omitempty"`
}

type PodSpec struct {
	NodeName                     string      `json:"nodeName,omitempty"`
	RuntimeClassName             string      `json:"runtimeClassName,omitempty"`
	AutomountServiceAccountToken *bool       `json:"automountServiceAccountToken,omitempty"`
	Containers                   []Container `json:"containers"`
	Volumes                      []Volume    `json:"volumes,omitempty"`
}

type PodTemplate struct {
	ObjectMeta PodMetadata `json:"metadata,omitempty"`
	Spec       PodSpec     `json:"spec"`
}

type SandboxSpec struct {
	OperatingMode   string      `json:"operatingMode,omitempty"`
	Service         *bool       `json:"service,omitempty"`
	FailedPodPolicy string      `json:"failedPodPolicy,omitempty"`
	PodTemplate     PodTemplate `json:"podTemplate"`
}

type Condition struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

type SandboxStatus struct {
	ServiceFQDN string      `json:"serviceFQDN,omitempty"`
	Service     string      `json:"service,omitempty"`
	Conditions  []Condition `json:"conditions,omitempty"`
	PodIPs      []string    `json:"podIPs,omitempty"`
	NodeName    string      `json:"nodeName,omitempty"`
}

// Sandbox models agents.x-k8s.io/v1beta1 Sandbox.
type Sandbox struct {
	APIVersion string        `json:"apiVersion"`
	Kind       string        `json:"kind"`
	Metadata   ObjectMeta    `json:"metadata"`
	Spec       SandboxSpec   `json:"spec"`
	Status     SandboxStatus `json:"status,omitempty"`
}

// IsReady reports whether the Sandbox Ready condition is True and not terminating.
func (s Sandbox) IsReady() bool {
	return s.Metadata.DeletionTimestamp == "" && hasReadyCondition(s.Status.Conditions)
}

type SandboxWarmPoolRef struct {
	Name string `json:"name"`
}

// SandboxClaimSpec matches extensions.agents.x-k8s.io/v1beta1 SandboxClaimSpec.
// Env and VolumeClaimTemplates are deliberately omitted so claims adopt warm pool
// sandboxes instead of forcing cold starts.
type SandboxClaimSpec struct {
	WarmPoolRef           SandboxWarmPoolRef `json:"warmPoolRef"`
	AdditionalPodMetadata PodMetadata        `json:"additionalPodMetadata,omitempty"`
}

type SandboxClaimSandboxStatus struct {
	Name        string   `json:"name,omitempty"`
	PodIPs      []string `json:"podIPs,omitempty"`
	ServiceFQDN string   `json:"serviceFQDN,omitempty"`
}

type SandboxClaimStatus struct {
	Conditions []Condition               `json:"conditions,omitempty"`
	Sandbox    SandboxClaimSandboxStatus `json:"sandbox,omitempty"`
}

// SandboxClaim models extensions.agents.x-k8s.io/v1beta1 SandboxClaim.
type SandboxClaim struct {
	APIVersion string             `json:"apiVersion"`
	Kind       string             `json:"kind"`
	Metadata   ObjectMeta         `json:"metadata"`
	Spec       SandboxClaimSpec   `json:"spec"`
	Status     SandboxClaimStatus `json:"status,omitempty"`
}

// IsReady reports whether the SandboxClaim Ready condition is True and not terminating.
func (c SandboxClaim) IsReady() bool {
	return c.Metadata.DeletionTimestamp == "" && hasReadyCondition(c.Status.Conditions)
}

func hasReadyCondition(conds []Condition) bool {
	for _, c := range conds {
		if c.Type == "Ready" && c.Status == "True" {
			return true
		}
	}
	return false
}

const (
	dns1123LabelMaxLen = 63
	sandboxNamePrefix  = "anyagent-sbx-"
	sandboxHashBytes   = 4
	sandboxSlugMaxLen  = dns1123LabelMaxLen - len(sandboxNamePrefix) - 1 - sandboxHashBytes*2
)

// SandboxName derives a deterministic DNS-1123 name (<= 63 chars) for tenantID.
func SandboxName(tenantID string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(tenantID) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
		default:
			if b.Len() > 0 && b.String()[b.Len()-1] != '-' {
				b.WriteByte('-')
			}
		}
	}
	slug := strings.Trim(b.String(), "-")
	sum := sha256.Sum256([]byte(tenantID))
	shortHash := hex.EncodeToString(sum[:sandboxHashBytes])
	if slug == "" {
		return sandboxNamePrefix + shortHash
	}
	if len(slug) > sandboxSlugMaxLen {
		slug = strings.TrimRight(slug[:sandboxSlugMaxLen], "-")
	}
	return sandboxNamePrefix + slug + "-" + shortHash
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

// K8sClient manages agents.x-k8s.io/v1beta1 Sandbox and
// extensions.agents.x-k8s.io/v1beta1 SandboxClaim resources over HTTP.
type K8sClient struct {
	baseURL          string
	namespace        string
	token            string
	client           *http.Client
	workerImage      string
	workerPort       int
	runtimeClassName string
	extraEnv         []EnvVar
	preferServiceDNS bool
	warmPoolName     string
}

// NewK8sClient initializes a Kubernetes API client from explicit config or
// in-cluster service account credentials.
func NewK8sClient(cfg K8sConfig) (*K8sClient, error) {
	apiServer := strings.TrimRight(strings.TrimSpace(cfg.APIServer), "/")
	if apiServer == "" {
		host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
		if host == "" || port == "" {
			return nil, errors.New("sandbox: APIServer is empty and not running in-cluster")
		}
		apiServer = "https://" + host + ":" + port
	}
	ns := strings.TrimSpace(cfg.Namespace)
	if ns == "" {
		if raw, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace"); err == nil {
			ns = strings.TrimSpace(string(raw))
		}
		if ns == "" {
			ns = "default"
		}
	}
	token := cfg.BearerToken
	if token == "" {
		if raw, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token"); err == nil {
			token = strings.TrimSpace(string(raw))
		}
	}
	hc := cfg.HTTPClient
	if hc == nil {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if caPEM, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"); err == nil {
			pool := x509.NewCertPool()
			if pool.AppendCertsFromPEM(caPEM) {
				tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
			}
		}
		hc = &http.Client{Transport: tr, Timeout: 30 * time.Second}
	}
	img := cfg.WorkerImage
	if img == "" {
		img = "anyagent:latest"
	}
	port := cfg.WorkerPort
	if port <= 0 {
		port = 9090
	}
	rc := cfg.RuntimeClassName
	if rc == "" {
		rc = GVisorRuntimeClass
	}
	return &K8sClient{
		baseURL:          apiServer,
		namespace:        ns,
		token:            token,
		client:           hc,
		workerImage:      img,
		workerPort:       port,
		runtimeClassName: rc,
		extraEnv:         append([]EnvVar(nil), cfg.ExtraEnv...),
		preferServiceDNS: cfg.PreferServiceDNS,
		warmPoolName:     strings.TrimSpace(cfg.WarmPoolName),
	}, nil
}

type RestoreSpec struct {
	NodeName          string
	HostImagePath     string
	WorkspaceHostPath string
}

func (k *K8sClient) BuildSandbox(tenantID string) Sandbox {
	return k.BuildSandboxWithRestore(tenantID, nil)
}

func (k *K8sClient) BuildSandboxWithRestore(tenantID string, restore *RestoreSpec) Sandbox {
	name := SandboxName(tenantID)
	svcEnabled := true
	automount := false
	labels := map[string]string{
		"app.kubernetes.io/name":       "anyagent-worker",
		"app.kubernetes.io/managed-by": "anyagent",
		LabelTenant:                    tenantID,
	}
	env := []EnvVar{
		{Name: "ANYAGENT_TENANT_ID", Value: tenantID},
		{Name: "ANYAGENT_WORKER_LISTEN", Value: fmt.Sprintf(":%d", k.workerPort)},
		{Name: "ANYAGENT_WORKSPACE", Value: "/workspace"},
	}
	env = append(env, k.extraEnv...)

	podAnnotations := map[string]string{
		LabelTenant: tenantID,
	}
	workspaceVol := Volume{Name: "workspace", EmptyDir: &EmptyDirVolumeSource{}}
	var nodeName string
	if restore != nil {
		nodeName = restore.NodeName
		if restore.HostImagePath != "" {
			podAnnotations[AnnotationRestoreHostImagePath] = restore.HostImagePath
		}
		if restore.WorkspaceHostPath != "" {
			workspaceVol = Volume{
				Name: "workspace",
				HostPath: &HostPathVolumeSource{
					Path: restore.WorkspaceHostPath,
					Type: "Directory",
				},
			}
		}
	}

	return Sandbox{
		APIVersion: AgentSandboxAPIVersion,
		Kind:       AgentSandboxKind,
		Metadata: ObjectMeta{
			Name:      name,
			Namespace: k.namespace,
			Labels:    labels,
		},
		Spec: SandboxSpec{
			OperatingMode:   "Running",
			Service:         &svcEnabled,
			FailedPodPolicy: "Recreate",
			PodTemplate: PodTemplate{
				ObjectMeta: PodMetadata{
					Labels: map[string]string{
						"app.kubernetes.io/name": "anyagent-worker",
						LabelTenant:              tenantID,
					},
					Annotations: podAnnotations,
				},
				Spec: PodSpec{
					NodeName:                     nodeName,
					RuntimeClassName:             k.runtimeClassName,
					AutomountServiceAccountToken: &automount,
					Containers: []Container{
						{
							Name:    "worker",
							Image:   k.workerImage,
							Command: []string{"anyagent-worker"},
							Env:     env,
							Ports: []ContainerPort{
								{Name: "grpc-bus", ContainerPort: k.workerPort, Protocol: "TCP"},
							},
							ReadinessProbe: &Probe{
								HTTPGet:       &HTTPGetAction{Path: "/healthz", Port: k.workerPort},
								PeriodSeconds: 2,
							},
							VolumeMounts: []VolumeMount{
								{Name: "workspace", MountPath: "/workspace"},
							},
						},
					},
					Volumes: []Volume{workspaceVol},
				},
			},
		},
	}
}

func (k *K8sClient) sandboxesURL(name string) string {
	return k.namespacedURL(AgentSandboxAPIVersion, "sandboxes", name)
}

func (k *K8sClient) sandboxClaimsURL(name string) string {
	return k.namespacedURL(AgentSandboxExtensionsAPIVersion, "sandboxclaims", name)
}

func (k *K8sClient) namespacedURL(apiVersion, resource, name string) string {
	base := fmt.Sprintf("%s/apis/%s/namespaces/%s/%s",
		k.baseURL, apiVersion, url.PathEscape(k.namespace), resource)
	if name == "" {
		return base
	}
	return base + "/" + url.PathEscape(name)
}

func (k *K8sClient) BuildSandboxClaim(tenantID string) SandboxClaim {
	name := SandboxName(tenantID)
	return SandboxClaim{
		APIVersion: AgentSandboxExtensionsAPIVersion,
		Kind:       SandboxClaimKind,
		Metadata: ObjectMeta{
			Name:      name,
			Namespace: k.namespace,
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "anyagent",
				LabelSafeTenant:                tenantID,
			},
		},
		Spec: SandboxClaimSpec{
			WarmPoolRef: SandboxWarmPoolRef{Name: k.warmPoolName},
			AdditionalPodMetadata: PodMetadata{
				Labels: map[string]string{
					LabelSafeTenant: tenantID,
				},
				Annotations: map[string]string{
					LabelTenant: tenantID,
				},
			},
		},
	}
}

func (k *K8sClient) doJSON(ctx context.Context, method, targetURL string, in any, out any) (int, error) {
	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, targetURL, body)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if k.token != "" {
		req.Header.Set("Authorization", "Bearer "+k.token)
	}
	resp, err := k.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode >= 200 && resp.StatusCode < 300 && out != nil && len(respBytes) > 0 {
		if err := json.Unmarshal(respBytes, out); err != nil {
			return resp.StatusCode, err
		}
	}
	if resp.StatusCode >= 400 && resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusConflict {
		return resp.StatusCode, fmt.Errorf("sandbox: k8s %s %s: status %d: %s",
			method, targetURL, resp.StatusCode, strings.TrimSpace(string(respBytes)))
	}
	return resp.StatusCode, nil
}

func (k *K8sClient) GetSandbox(ctx context.Context, name string) (Sandbox, bool, error) {
	var sbx Sandbox
	code, err := k.doJSON(ctx, http.MethodGet, k.sandboxesURL(name), nil, &sbx)
	if err != nil {
		return Sandbox{}, false, err
	}
	if code == http.StatusNotFound {
		return Sandbox{}, false, nil
	}
	return sbx, true, nil
}

func (k *K8sClient) EnsureSandbox(ctx context.Context, tenantID string) (Sandbox, error) {
	return k.EnsureSandboxWithRestore(ctx, tenantID, nil)
}

func (k *K8sClient) EnsureSandboxWithRestore(ctx context.Context, tenantID string, restore *RestoreSpec) (Sandbox, error) {
	desired := k.BuildSandboxWithRestore(tenantID, restore)
	return ensureCR(ctx, k, k.sandboxesURL(""), k.sandboxesURL(desired.Metadata.Name), desired)
}

func (k *K8sClient) GetSandboxClaim(ctx context.Context, name string) (SandboxClaim, bool, error) {
	var claim SandboxClaim
	code, err := k.doJSON(ctx, http.MethodGet, k.sandboxClaimsURL(name), nil, &claim)
	if err != nil {
		return SandboxClaim{}, false, err
	}
	if code == http.StatusNotFound {
		return SandboxClaim{}, false, nil
	}
	return claim, true, nil
}

func (k *K8sClient) EnsureSandboxClaim(ctx context.Context, tenantID string) (SandboxClaim, error) {
	desired := k.BuildSandboxClaim(tenantID)
	return ensureCR(ctx, k, k.sandboxClaimsURL(""), k.sandboxClaimsURL(desired.Metadata.Name), desired)
}

func ensureCR[T any](ctx context.Context, k *K8sClient, listURL, itemURL string, desired T) (T, error) {
	var zero, existing T
	code, err := k.doJSON(ctx, http.MethodGet, itemURL, nil, &existing)
	if err != nil {
		return zero, err
	}
	if code != http.StatusNotFound {
		return existing, nil
	}
	var created T
	code, err = k.doJSON(ctx, http.MethodPost, listURL, desired, &created)
	if err != nil {
		return zero, err
	}
	if code == http.StatusConflict {
		var got T
		gCode, getErr := k.doJSON(ctx, http.MethodGet, itemURL, nil, &got)
		if getErr != nil || gCode == http.StatusNotFound {
			return zero, fmt.Errorf("sandbox: conflict creating %s and refetch failed: %w", itemURL, getErr)
		}
		return got, nil
	}
	return created, nil
}

func (k *K8sClient) EndpointFor(sbx Sandbox) (string, bool) {
	if !sbx.IsReady() {
		return "", false
	}
	return k.endpointFromNet(sbx.Status.PodIPs, sbx.Status.ServiceFQDN)
}

func (k *K8sClient) EndpointForClaim(claim SandboxClaim) (string, bool) {
	if !claim.IsReady() {
		return "", false
	}
	return k.endpointFromNet(claim.Status.Sandbox.PodIPs, claim.Status.Sandbox.ServiceFQDN)
}

func (k *K8sClient) endpointFromNet(podIPs []string, serviceFQDN string) (string, bool) {
	portStr := strconv.Itoa(k.workerPort)
	if k.preferServiceDNS && serviceFQDN != "" {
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

func (k *K8sClient) WaitReady(ctx context.Context, tenantID string, pollInterval time.Duration) (string, error) {
	return k.WaitReadyWithRestore(ctx, tenantID, pollInterval, nil)
}

func (k *K8sClient) WaitReadyWithRestore(ctx context.Context, tenantID string, pollInterval time.Duration, restore *RestoreSpec) (string, error) {
	if pollInterval <= 0 {
		pollInterval = 200 * time.Millisecond
	}
	name := SandboxName(tenantID)
	check := func() (string, bool, error) {
		if k.warmPoolName != "" {
			claim, err := k.EnsureSandboxClaim(ctx, tenantID)
			if err != nil {
				return "", false, err
			}
			ep, ok := k.EndpointForClaim(claim)
			return ep, ok, nil
		}
		sbx, err := k.EnsureSandboxWithRestore(ctx, tenantID, restore)
		if err != nil {
			return "", false, err
		}
		ep, ok := k.EndpointFor(sbx)
		return ep, ok, nil
	}
	if ep, ok, err := check(); err != nil || ok {
		return ep, err
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("sandbox: wait ready for tenant %q (%s): %w", tenantID, name, ctx.Err())
		case <-ticker.C:
			if ep, ok, err := check(); err != nil || ok {
				return ep, err
			}
		}
	}
}

// DeleteSandbox deletes the tenant's SandboxClaim (in warm pool mode) or direct
// Sandbox CR; a missing resource is a no-op.
func (k *K8sClient) DeleteSandbox(ctx context.Context, tenantID string) error {
	target := k.sandboxesURL(SandboxName(tenantID))
	if k.warmPoolName != "" {
		target = k.sandboxClaimsURL(SandboxName(tenantID))
	}
	_, err := k.doJSON(ctx, http.MethodDelete, target, nil, nil)
	return err
}

type podStatus struct {
	Phase             string      `json:"phase"`
	Reason            string      `json:"reason,omitempty"`
	PodIP             string      `json:"podIP,omitempty"`
	HostIP            string      `json:"hostIP,omitempty"`
	Conditions        []Condition `json:"conditions,omitempty"`
	ContainerStatuses []struct {
		Name        string `json:"name"`
		Ready       bool   `json:"ready"`
		ContainerID string `json:"containerID"`
	} `json:"containerStatuses"`
}

type podItem struct {
	Metadata ObjectMeta `json:"metadata,omitempty"`
	Spec     struct {
		NodeName string `json:"nodeName,omitempty"`
	} `json:"spec,omitempty"`
	Status podStatus `json:"status"`
}

type podList struct {
	Items []podItem `json:"items"`
}

type nodeItem struct {
	Metadata ObjectMeta `json:"metadata,omitempty"`
	Status   struct {
		Conditions []Condition `json:"conditions,omitempty"`
	} `json:"status"`
}

type nodeList struct {
	Items []nodeItem `json:"items"`
}

type SandboxSnapshot struct {
	SandboxName string
	PodName     string
	PodUID      string
	NodeName    string
	HostIP      string
	ContainerID string
	Endpoint    string
	Healthy     bool
	Reason      string
}

func stripContainerRuntimePrefix(raw string) string {
	if idx := strings.Index(raw, "://"); idx >= 0 {
		return raw[idx+3:]
	}
	return raw
}

func firstContainerID(items ...podItem) string {
	for _, pod := range items {
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.ContainerID == "" {
				continue
			}
			return stripContainerRuntimePrefix(cs.ContainerID)
		}
	}
	return ""
}

func conditionValue(conds []Condition, condType string) (Condition, bool) {
	for _, c := range conds {
		if c.Type == condType {
			return c, true
		}
	}
	return Condition{}, false
}

func conditionReason(conds []Condition, fallback string) string {
	if c, ok := conditionValue(conds, "Ready"); ok {
		if c.Reason != "" {
			return c.Reason
		}
		if c.Message != "" {
			return c.Message
		}
	}
	return fallback
}

func (k *K8sClient) backingPods(ctx context.Context, tenantID, podNameHint string) ([]podItem, error) {
	if podNameHint != "" {
		var pod podItem
		podURL := fmt.Sprintf("%s/api/v1/namespaces/%s/pods/%s",
			k.baseURL, url.PathEscape(k.namespace), url.PathEscape(podNameHint))
		code, err := k.doJSON(ctx, http.MethodGet, podURL, nil, &pod)
		if err != nil {
			return nil, err
		}
		if code != http.StatusNotFound {
			return []podItem{pod}, nil
		}
	}
	labelKey := LabelTenant
	if k.warmPoolName != "" {
		labelKey = LabelSafeTenant
	}
	selector := url.QueryEscape(labelKey + "=" + tenantID)
	podsURL := fmt.Sprintf("%s/api/v1/namespaces/%s/pods?labelSelector=%s",
		k.baseURL, url.PathEscape(k.namespace), selector)
	var list podList
	if _, err := k.doJSON(ctx, http.MethodGet, podsURL, nil, &list); err != nil {
		return nil, err
	}
	return list.Items, nil
}

// ResolveContainerID queries the backing Sandbox Pod for tenantID and returns
// the stripped OCI container ID suitable for `runsc checkpoint`.
func (k *K8sClient) ResolveContainerID(ctx context.Context, tenantID string) (string, error) {
	var podHint string
	if k.warmPoolName != "" {
		if claim, ok, err := k.GetSandboxClaim(ctx, SandboxName(tenantID)); err != nil {
			return "", err
		} else if ok {
			podHint = claim.Status.Sandbox.Name
		}
	}
	pods, err := k.backingPods(ctx, tenantID, podHint)
	if err != nil {
		return "", err
	}
	if cid := firstContainerID(pods...); cid != "" {
		return cid, nil
	}
	return "", fmt.Errorf("sandbox: no running containerID found for tenant %q", tenantID)
}

// InspectSandbox probes the tenant's Sandbox/SandboxClaim, backing Pod, and
// host Node readiness to detect node crashes or pod replacements.
func (k *K8sClient) InspectSandbox(ctx context.Context, tenantID string) (SandboxSnapshot, error) {
	name := SandboxName(tenantID)
	snap := SandboxSnapshot{SandboxName: name}
	var podHint string

	if k.warmPoolName != "" {
		claim, ok, err := k.GetSandboxClaim(ctx, name)
		if err != nil {
			return snap, err
		}
		if !ok {
			snap.Reason = "sandboxclaim not found"
			return snap, nil
		}
		podHint = claim.Status.Sandbox.Name
		snap.PodName = podHint
		if claim.Metadata.DeletionTimestamp != "" {
			snap.Reason = "sandboxclaim terminating"
			return snap, nil
		}
		if !claim.IsReady() {
			snap.Reason = conditionReason(claim.Status.Conditions, "sandboxclaim not ready")
			return snap, nil
		}
		ep, ok := k.EndpointForClaim(claim)
		if !ok {
			snap.Reason = "sandboxclaim endpoint unavailable"
			return snap, nil
		}
		snap.Endpoint = ep
	} else {
		sbx, ok, err := k.GetSandbox(ctx, name)
		if err != nil {
			return snap, err
		}
		if !ok {
			snap.Reason = "sandbox not found"
			return snap, nil
		}
		snap.NodeName = sbx.Status.NodeName
		if sbx.Metadata.DeletionTimestamp != "" {
			snap.Reason = "sandbox terminating"
			return snap, nil
		}
		if !sbx.IsReady() {
			snap.Reason = conditionReason(sbx.Status.Conditions, "sandbox not ready")
			return snap, nil
		}
		ep, ok := k.EndpointFor(sbx)
		if !ok {
			snap.Reason = "sandbox endpoint unavailable"
			return snap, nil
		}
		snap.Endpoint = ep
	}

	pods, err := k.backingPods(ctx, tenantID, podHint)
	if err != nil {
		return snap, err
	}
	if len(pods) == 0 {
		snap.Reason = "pod not found"
		return snap, nil
	}
	pod := pods[0]
	if pod.Metadata.Name != "" {
		snap.PodName = pod.Metadata.Name
	}
	if pod.Metadata.UID != "" {
		snap.PodUID = pod.Metadata.UID
	}
	if pod.Spec.NodeName != "" {
		snap.NodeName = pod.Spec.NodeName
	}
	if pod.Status.HostIP != "" {
		snap.HostIP = pod.Status.HostIP
	}
	snap.ContainerID = firstContainerID(pod)
	if pod.Metadata.DeletionTimestamp != "" {
		snap.Reason = "pod terminating"
		return snap, nil
	}
	switch pod.Status.Phase {
	case "Failed", "Succeeded", "Unknown":
		if pod.Status.Reason != "" {
			snap.Reason = pod.Status.Reason
		} else {
			snap.Reason = "pod phase " + pod.Status.Phase
		}
		return snap, nil
	}
	if pod.Status.Reason == "NodeLost" {
		snap.Reason = "NodeLost"
		return snap, nil
	}
	if cond, ok := conditionValue(pod.Status.Conditions, "Ready"); ok && cond.Status != "True" {
		snap.Reason = conditionReason(pod.Status.Conditions, "pod not ready")
		return snap, nil
	}
	if snap.ContainerID == "" {
		snap.Reason = "containerID missing"
		return snap, nil
	}
	if snap.NodeName != "" {
		var node nodeItem
		nodeURL := fmt.Sprintf("%s/api/v1/nodes/%s", k.baseURL, url.PathEscape(snap.NodeName))
		code, err := k.doJSON(ctx, http.MethodGet, nodeURL, nil, &node)
		if err == nil && code >= 200 && code < 300 {
			if cond, ok := conditionValue(node.Status.Conditions, "Ready"); ok && cond.Status != "True" {
				snap.Reason = "node not ready (" + snap.NodeName + ")"
				return snap, nil
			}
		}
	}
	snap.Healthy = true
	return snap, nil
}

// DeleteAndWaitGone deletes the tenant's Sandbox or SandboxClaim and polls
// until the Kubernetes API reports NotFound so replacement provisioning starts clean.
func (k *K8sClient) DeleteAndWaitGone(ctx context.Context, tenantID string, pollInterval time.Duration) error {
	if err := k.DeleteSandbox(ctx, tenantID); err != nil {
		return err
	}
	if pollInterval <= 0 {
		pollInterval = 100 * time.Millisecond
	}
	name := SandboxName(tenantID)
	gone := func() (bool, error) {
		if k.warmPoolName != "" {
			_, ok, err := k.GetSandboxClaim(ctx, name)
			return !ok, err
		}
		_, ok, err := k.GetSandbox(ctx, name)
		return !ok, err
	}
	if ok, err := gone(); err != nil || ok {
		return err
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if ok, err := gone(); err != nil || ok {
				return err
			}
		}
	}
}

func (k *K8sClient) ResolveNodeAgentEndpoint(ctx context.Context, nodeName string, port int) (string, error) {
	if strings.TrimSpace(nodeName) == "" {
		return "", errors.New("sandbox: empty nodeName for node-agent resolution")
	}
	if port <= 0 {
		port = 9091
	}
	podsURL := fmt.Sprintf("%s/api/v1/namespaces/%s/pods?labelSelector=%s&fieldSelector=%s",
		k.baseURL,
		url.PathEscape(k.namespace),
		url.QueryEscape(NodeAgentLabelSelector),
		url.QueryEscape("spec.nodeName="+nodeName),
	)
	var list podList
	if _, err := k.doJSON(ctx, http.MethodGet, podsURL, nil, &list); err != nil {
		return "", err
	}
	portStr := strconv.Itoa(port)
	for _, pod := range list.Items {
		if pod.Metadata.DeletionTimestamp != "" || pod.Status.PodIP == "" {
			continue
		}
		if pod.Status.Phase != "" && pod.Status.Phase != "Running" {
			continue
		}
		return "http://" + joinHostPortIfMissing(pod.Status.PodIP, portStr), nil
	}
	return "", fmt.Errorf("sandbox: no running node-agent pod found on node %q", nodeName)
}

func (k *K8sClient) SelectReadyNode(ctx context.Context, excludeNode string) (string, error) {
	listURL := fmt.Sprintf("%s/api/v1/nodes?labelSelector=%s",
		k.baseURL, url.QueryEscape(LabelGVisorNode+"=true"))
	var list nodeList
	if _, err := k.doJSON(ctx, http.MethodGet, listURL, nil, &list); err != nil {
		return "", err
	}
	if name := pickReadyNode(list.Items, excludeNode); name != "" {
		return name, nil
	}
	var all nodeList
	if _, err := k.doJSON(ctx, http.MethodGet, k.baseURL+"/api/v1/nodes", nil, &all); err != nil {
		return "", err
	}
	if name := pickReadyNode(all.Items, excludeNode); name != "" {
		return name, nil
	}
	return "", fmt.Errorf("sandbox: no ready node available (excluded %q)", excludeNode)
}

func pickReadyNode(nodes []nodeItem, excludeNode string) string {
	for _, n := range nodes {
		if n.Metadata.Name == "" || n.Metadata.Name == excludeNode {
			continue
		}
		if cond, ok := conditionValue(n.Status.Conditions, "Ready"); ok && cond.Status != "True" {
			continue
		}
		return n.Metadata.Name
	}
	return ""
}
