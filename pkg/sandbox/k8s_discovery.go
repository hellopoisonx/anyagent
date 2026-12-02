package sandbox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

func (k *K8sClient) backingPods(ctx context.Context, tenantID, podNameHint string) ([]podItem, error) {
	if podNameHint != "" {
		var pod podItem
		podURL := fmt.Sprintf("%s/api/v1/namespaces/%s/pods/%s",
			k.cfg.APIServer, url.PathEscape(k.cfg.Namespace), url.PathEscape(podNameHint))
		if err := k.doJSON(ctx, http.MethodGet, podURL, nil, &pod); err == nil {
			return []podItem{pod}, nil
		} else if !errors.Is(err, errK8sNotFound) {
			return nil, err
		}
	}
	labelKey := labelTenant
	if k.warmPoolEnabled() {
		labelKey = labelSafeTenant
	}
	selector := url.QueryEscape(labelKey + "=" + tenantID)
	podsURL := fmt.Sprintf("%s/api/v1/namespaces/%s/pods?labelSelector=%s",
		k.cfg.APIServer, url.PathEscape(k.cfg.Namespace), selector)
	var list podList
	if err := k.doJSON(ctx, http.MethodGet, podsURL, nil, &list); err != nil {
		return nil, err
	}
	return list.Items, nil
}

// resolveContainerID queries the backing Sandbox Pod for tenantID and returns
// the stripped OCI container ID suitable for `runsc checkpoint`.
func (k *K8sClient) resolveContainerID(ctx context.Context, tenantID string) (string, error) {
	var podHint string
	if k.warmPoolEnabled() {
		if claim, ok, err := k.getSandboxClaim(ctx, tenantID); err != nil {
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

type primaryResourceState struct {
	podHint  string
	nodeName string
	endpoint string
	healthy  bool
	reason   string
}

type primaryResourceSummary struct {
	kind       string
	exists     bool
	deleting   bool
	ready      bool
	conds      []condition
	endpoint   string
	endpointOK bool
	podHint    string
	nodeName   string
}

func (k *K8sClient) inspectSandboxSummary(ctx context.Context, tenantID string) (primaryResourceSummary, error) {
	sbx, exists, err := k.getSandbox(ctx, tenantID)
	if err != nil {
		return primaryResourceSummary{}, err
	}
	summary := primaryResourceSummary{kind: "sandbox", exists: exists}
	if exists {
		summary.nodeName = sbx.Status.NodeName
		summary.deleting = sbx.Metadata.DeletionTimestamp != ""
		summary.ready = sbx.isReady()
		summary.conds = sbx.Status.Conditions
		summary.endpoint, summary.endpointOK = k.endpointFor(sbx)
	}
	return summary, nil
}

func (k *K8sClient) inspectClaimSummary(ctx context.Context, tenantID string) (primaryResourceSummary, error) {
	claim, exists, err := k.getSandboxClaim(ctx, tenantID)
	if err != nil {
		return primaryResourceSummary{}, err
	}
	summary := primaryResourceSummary{kind: "sandboxclaim", exists: exists}
	if exists {
		summary.podHint = claim.Status.Sandbox.Name
		summary.deleting = claim.Metadata.DeletionTimestamp != ""
		summary.ready = claim.isReady()
		summary.conds = claim.Status.Conditions
		summary.endpoint, summary.endpointOK = k.endpointForClaim(claim)
	}
	return summary, nil
}

func (k *K8sClient) inspectPrimaryResource(ctx context.Context, tenantID string) (primaryResourceState, error) {
	var (
		summary primaryResourceSummary
		err     error
	)
	if k.warmPoolEnabled() {
		summary, err = k.inspectClaimSummary(ctx, tenantID)
	} else {
		summary, err = k.inspectSandboxSummary(ctx, tenantID)
	}
	if err != nil {
		return primaryResourceState{}, err
	}
	state := primaryResourceState{
		podHint:  summary.podHint,
		nodeName: summary.nodeName,
	}
	switch {
	case !summary.exists:
		state.reason = summary.kind + " not found"
	case summary.deleting:
		state.reason = summary.kind + " terminating"
	case !summary.ready:
		state.reason = conditionReason(summary.conds, summary.kind+" not ready")
	case !summary.endpointOK:
		state.reason = summary.kind + " endpoint unavailable"
	default:
		state.endpoint = summary.endpoint
		state.healthy = true
	}
	return state, nil
}

func inspectPodHealth(pod podItem, snap *SandboxSnapshot) bool {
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
		return false
	}
	switch pod.Status.Phase {
	case "Failed", "Succeeded", "Unknown":
		if pod.Status.Reason != "" {
			snap.Reason = pod.Status.Reason
		} else {
			snap.Reason = "pod phase " + pod.Status.Phase
		}
		return false
	}
	if pod.Status.Reason == "NodeLost" {
		snap.Reason = "NodeLost"
		return false
	}
	if cond, ok := conditionValue(pod.Status.Conditions, "Ready"); ok && cond.Status != "True" {
		snap.Reason = conditionReason(pod.Status.Conditions, "pod not ready")
		return false
	}
	if snap.ContainerID == "" {
		snap.Reason = "containerID missing"
		return false
	}
	return true
}

func (k *K8sClient) checkNodeReady(ctx context.Context, nodeName string) (bool, string, error) {
	if nodeName == "" {
		return true, "", nil
	}
	var node nodeItem
	nodeURL := fmt.Sprintf("%s/api/v1/nodes/%s", k.cfg.APIServer, url.PathEscape(nodeName))
	if err := k.doJSON(ctx, http.MethodGet, nodeURL, nil, &node); err != nil {
		if errors.Is(err, errK8sNotFound) {
			return false, "node not found (" + nodeName + ")", nil
		}
		return false, "", err
	}
	if cond, ok := conditionValue(node.Status.Conditions, "Ready"); ok && cond.Status != "True" {
		return false, "node not ready (" + nodeName + ")", nil
	}
	return true, "", nil
}

func (k *K8sClient) InspectSandbox(ctx context.Context, tenantID string) (SandboxSnapshot, error) {
	snap := SandboxSnapshot{SandboxName: SandboxName(tenantID)}

	primary, err := k.inspectPrimaryResource(ctx, tenantID)
	if err != nil {
		return snap, err
	}
	snap.PodName = primary.podHint
	snap.NodeName = primary.nodeName
	snap.Endpoint = primary.endpoint
	if !primary.healthy {
		snap.Reason = primary.reason
		return snap, nil
	}

	pods, err := k.backingPods(ctx, tenantID, primary.podHint)
	if err != nil {
		return snap, err
	}
	if len(pods) == 0 {
		snap.Reason = "pod not found"
		return snap, nil
	}
	if !inspectPodHealth(pods[0], &snap) {
		return snap, nil
	}
	ready, reason, err := k.checkNodeReady(ctx, snap.NodeName)
	if err != nil {
		return snap, err
	}
	if !ready {
		snap.Reason = reason
		return snap, nil
	}
	snap.Healthy = true
	return snap, nil
}

func (k *K8sClient) ResolveNodeAgentEndpoint(ctx context.Context, nodeName string, port int) (string, error) {
	if strings.TrimSpace(nodeName) == "" {
		return "", errors.New("sandbox: empty nodeName for node-agent resolution")
	}
	if port <= 0 {
		port = 9091
	}
	podsURL := fmt.Sprintf("%s/api/v1/namespaces/%s/pods?labelSelector=%s&fieldSelector=%s",
		k.cfg.APIServer,
		url.PathEscape(k.cfg.Namespace),
		url.QueryEscape(nodeAgentLabelSelector),
		url.QueryEscape("spec.nodeName="+nodeName),
	)
	var list podList
	if err := k.doJSON(ctx, http.MethodGet, podsURL, nil, &list); err != nil {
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
		k.cfg.APIServer, url.QueryEscape(labelGVisorNode+"=true"))
	var list nodeList
	if err := k.doJSON(ctx, http.MethodGet, listURL, nil, &list); err != nil {
		return "", err
	}
	if name := pickReadyNode(list.Items, excludeNode); name != "" {
		return name, nil
	}
	var all nodeList
	if err := k.doJSON(ctx, http.MethodGet, k.cfg.APIServer+"/api/v1/nodes", nil, &all); err != nil {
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
