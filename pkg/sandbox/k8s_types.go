package sandbox

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// GVisorRuntimeClass is the default Kubernetes RuntimeClassName for tenant worker sandboxes.
const GVisorRuntimeClass = "gvisor"

const (
	agentSandboxAPIVersion           = "agents.x-k8s.io/v1beta1"
	agentSandboxExtensionsAPIVersion = "extensions.agents.x-k8s.io/v1beta1"
	agentSandboxKind                 = "Sandbox"
	sandboxClaimKind                 = "SandboxClaim"
	labelTenant                      = "anyagent.io/tenant"
	labelSafeTenant                  = "sandbox.users.io/tenant"
	labelGVisorNode                  = "sandbox.gvisor.dev/enabled"
	annotationRestoreHostImagePath   = "dev.gvisor.internal.restore.host-image-path"
	nodeAgentLabelSelector           = "app.kubernetes.io/name=anyagent-node-agent"
)

// EnvVar specifies an environment variable injected into provisioned worker containers.
type EnvVar struct {
	Name  string `json:"name"`
	Value string `json:"value,omitempty"`
}

// RestoreSpec configures optional pre-start gVisor restore hints for a replacement Sandbox.
type RestoreSpec struct {
	NodeName          string
	HostImagePath     string
	WorkspaceHostPath string
}

// SandboxSnapshot captures the observed Kubernetes state of a tenant's sandbox and backing pod.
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

type objectMeta struct {
	Name              string            `json:"name,omitempty"`
	Namespace         string            `json:"namespace,omitempty"`
	UID               string            `json:"uid,omitempty"`
	Labels            map[string]string `json:"labels,omitempty"`
	Annotations       map[string]string `json:"annotations,omitempty"`
	DeletionTimestamp string            `json:"deletionTimestamp,omitempty"`
}

type podMetadata struct {
	Labels      map[string]string `json:"labels,omitempty"`
	Annotations map[string]string `json:"annotations,omitempty"`
}

type containerPort struct {
	Name          string `json:"name,omitempty"`
	ContainerPort int    `json:"containerPort"`
	Protocol      string `json:"protocol,omitempty"`
}

type httpGetAction struct {
	Path string `json:"path"`
	Port int    `json:"port"`
}

type probe struct {
	HTTPGet       *httpGetAction `json:"httpGet,omitempty"`
	PeriodSeconds int            `json:"periodSeconds,omitempty"`
}

type volumeMount struct {
	Name      string `json:"name"`
	MountPath string `json:"mountPath"`
}

type container struct {
	Name           string          `json:"name"`
	Image          string          `json:"image"`
	Command        []string        `json:"command,omitempty"`
	Args           []string        `json:"args,omitempty"`
	Env            []EnvVar        `json:"env,omitempty"`
	Ports          []containerPort `json:"ports,omitempty"`
	ReadinessProbe *probe          `json:"readinessProbe,omitempty"`
	VolumeMounts   []volumeMount   `json:"volumeMounts,omitempty"`
}

type emptyDirVolumeSource struct{}

type hostPathVolumeSource struct {
	Path string `json:"path"`
	Type string `json:"type,omitempty"`
}

type volume struct {
	Name     string                `json:"name"`
	EmptyDir *emptyDirVolumeSource `json:"emptyDir,omitempty"`
	HostPath *hostPathVolumeSource `json:"hostPath,omitempty"`
}

type podSpec struct {
	NodeName                     string      `json:"nodeName,omitempty"`
	RuntimeClassName             string      `json:"runtimeClassName,omitempty"`
	AutomountServiceAccountToken *bool       `json:"automountServiceAccountToken,omitempty"`
	Containers                   []container `json:"containers"`
	Volumes                      []volume    `json:"volumes,omitempty"`
}

type podTemplate struct {
	ObjectMeta podMetadata `json:"metadata,omitempty"`
	Spec       podSpec     `json:"spec"`
}

type sandboxSpec struct {
	OperatingMode   string      `json:"operatingMode,omitempty"`
	Service         *bool       `json:"service,omitempty"`
	FailedPodPolicy string      `json:"failedPodPolicy,omitempty"`
	PodTemplate     podTemplate `json:"podTemplate"`
}

type condition struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
}

type sandboxStatus struct {
	ServiceFQDN string      `json:"serviceFQDN,omitempty"`
	Service     string      `json:"service,omitempty"`
	Conditions  []condition `json:"conditions,omitempty"`
	PodIPs      []string    `json:"podIPs,omitempty"`
	NodeName    string      `json:"nodeName,omitempty"`
}

type sandboxCR struct {
	APIVersion string        `json:"apiVersion"`
	Kind       string        `json:"kind"`
	Metadata   objectMeta    `json:"metadata"`
	Spec       sandboxSpec   `json:"spec"`
	Status     sandboxStatus `json:"status,omitempty"`
}

func (s sandboxCR) isReady() bool {
	return s.Metadata.DeletionTimestamp == "" && hasReadyCondition(s.Status.Conditions)
}

type sandboxWarmPoolRef struct {
	Name string `json:"name"`
}

// sandboxClaimSpec matches extensions.agents.x-k8s.io/v1beta1 SandboxClaimSpec.
// Env and VolumeClaimTemplates are deliberately omitted so claims adopt warm pool
// sandboxes instead of forcing cold starts.
type sandboxClaimSpec struct {
	WarmPoolRef           sandboxWarmPoolRef `json:"warmPoolRef"`
	AdditionalPodMetadata podMetadata        `json:"additionalPodMetadata,omitempty"`
}

type sandboxClaimSandboxStatus struct {
	Name        string   `json:"name,omitempty"`
	PodIPs      []string `json:"podIPs,omitempty"`
	ServiceFQDN string   `json:"serviceFQDN,omitempty"`
}

type sandboxClaimStatus struct {
	Conditions []condition               `json:"conditions,omitempty"`
	Sandbox    sandboxClaimSandboxStatus `json:"sandbox,omitempty"`
}

type sandboxClaim struct {
	APIVersion string             `json:"apiVersion"`
	Kind       string             `json:"kind"`
	Metadata   objectMeta         `json:"metadata"`
	Spec       sandboxClaimSpec   `json:"spec"`
	Status     sandboxClaimStatus `json:"status,omitempty"`
}

func (c sandboxClaim) isReady() bool {
	return c.Metadata.DeletionTimestamp == "" && hasReadyCondition(c.Status.Conditions)
}

type podStatus struct {
	Phase             string      `json:"phase"`
	Reason            string      `json:"reason,omitempty"`
	PodIP             string      `json:"podIP,omitempty"`
	HostIP            string      `json:"hostIP,omitempty"`
	Conditions        []condition `json:"conditions,omitempty"`
	ContainerStatuses []struct {
		Name        string `json:"name"`
		Ready       bool   `json:"ready"`
		ContainerID string `json:"containerID"`
	} `json:"containerStatuses"`
}

type podItem struct {
	Metadata objectMeta `json:"metadata,omitempty"`
	Spec     struct {
		NodeName string `json:"nodeName,omitempty"`
	} `json:"spec,omitempty"`
	Status podStatus `json:"status"`
}

type podList struct {
	Items []podItem `json:"items"`
}

type nodeItem struct {
	Metadata objectMeta `json:"metadata,omitempty"`
	Status   struct {
		Conditions []condition `json:"conditions,omitempty"`
	} `json:"status"`
}

type nodeList struct {
	Items []nodeItem `json:"items"`
}

func hasReadyCondition(conds []condition) bool {
	for _, c := range conds {
		if c.Type == "Ready" && c.Status == "True" {
			return true
		}
	}
	return false
}

func conditionValue(conds []condition, condType string) (condition, bool) {
	for _, c := range conds {
		if c.Type == condType {
			return c, true
		}
	}
	return condition{}, false
}

func conditionReason(conds []condition, fallback string) string {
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
