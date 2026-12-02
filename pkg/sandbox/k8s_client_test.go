package sandbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestNewK8sClientHandlesWrappedDefaultTransport(t *testing.T) {
	orig := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = orig })
	http.DefaultTransport = roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return nil, errors.New("unused")
	})

	client, err := NewK8sClient(K8sConfig{
		APIServer: "http://127.0.0.1:1",
		Namespace: "anyagent",
	})
	if err != nil {
		t.Fatalf("NewK8sClient with wrapped DefaultTransport: %v", err)
	}
	if client.cfg.HTTPClient == nil {
		t.Fatal("expected non-nil http.Client")
	}
}

func TestK8sClientGetSandboxAndClaimAcceptTenantIDAndClassifyErrors(t *testing.T) {
	ctx := context.Background()
	tenant := "acme-corp"
	wantName := SandboxName(tenant)

	var (
		sbxStatus   = http.StatusOK
		claimStatus = http.StatusOK
		gotPaths    []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPaths = append(gotPaths, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "/sandboxes/"):
			w.WriteHeader(sbxStatus)
			if sbxStatus == http.StatusOK {
				_ = json.NewEncoder(w).Encode(sandboxCR{Metadata: objectMeta{Name: wantName}})
			}
		case strings.Contains(r.URL.Path, "/sandboxclaims/"):
			w.WriteHeader(claimStatus)
			if claimStatus == http.StatusOK {
				_ = json.NewEncoder(w).Encode(sandboxClaim{Metadata: objectMeta{Name: wantName}})
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client, err := NewK8sClient(K8sConfig{APIServer: srv.URL, Namespace: "anyagent"})
	if err != nil {
		t.Fatal(err)
	}

	sbx, ok, err := client.getSandbox(ctx, tenant)
	if err != nil || !ok || sbx.Metadata.Name != wantName {
		t.Fatalf("getSandbox(200) = (%+v, %v, %v), want name %q", sbx, ok, err, wantName)
	}
	claim, ok, err := client.getSandboxClaim(ctx, tenant)
	if err != nil || !ok || claim.Metadata.Name != wantName {
		t.Fatalf("getSandboxClaim(200) = (%+v, %v, %v), want name %q", claim, ok, err, wantName)
	}

	sbxStatus = http.StatusNotFound
	claimStatus = http.StatusNotFound
	if _, ok, err := client.getSandbox(ctx, tenant); err != nil || ok {
		t.Fatalf("getSandbox(404) = (ok=%v, err=%v), want (false, nil)", ok, err)
	}
	if _, ok, err := client.getSandboxClaim(ctx, tenant); err != nil || ok {
		t.Fatalf("getSandboxClaim(404) = (ok=%v, err=%v), want (false, nil)", ok, err)
	}

	sbxStatus = http.StatusConflict
	claimStatus = http.StatusInternalServerError
	if _, _, err := client.getSandbox(ctx, tenant); !errors.Is(err, errK8sConflict) {
		t.Fatalf("getSandbox(409) err = %v, want errK8sConflict", err)
	}
	if _, _, err := client.getSandboxClaim(ctx, tenant); err == nil {
		t.Fatal("getSandboxClaim(500) = nil, want error")
	}
}

func TestK8sClientListQueriesPropagate404And409Errors(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		status int
		want   error
	}{
		{"404", http.StatusNotFound, errK8sNotFound},
		{"409", http.StatusConflict, errK8sConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "api error", tc.status)
			}))
			defer srv.Close()

			client, err := NewK8sClient(K8sConfig{APIServer: srv.URL, Namespace: "anyagent"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := client.backingPods(ctx, "t1", ""); !errors.Is(err, tc.want) {
				t.Errorf("backingPods(%s) err = %v, want %v", tc.name, err, tc.want)
			}
			if _, err := client.ResolveNodeAgentEndpoint(ctx, "node-1", 9091); !errors.Is(err, tc.want) {
				t.Errorf("ResolveNodeAgentEndpoint(%s) err = %v, want %v", tc.name, err, tc.want)
			}
			if _, err := client.SelectReadyNode(ctx, "node-1"); !errors.Is(err, tc.want) {
				t.Errorf("SelectReadyNode(%s) err = %v, want %v", tc.name, err, tc.want)
			}
		})
	}
}

func TestK8sClientDeleteSandboxTreats404AsNoOpAndPropagates500(t *testing.T) {
	ctx := context.Background()
	status := http.StatusNotFound
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
	}))
	defer srv.Close()

	client, err := NewK8sClient(K8sConfig{APIServer: srv.URL, Namespace: "anyagent"})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.deleteSandbox(ctx, "t1"); err != nil {
		t.Fatalf("deleteSandbox(404) = %v, want nil", err)
	}
	status = http.StatusInternalServerError
	if err := client.deleteSandbox(ctx, "t1"); err == nil {
		t.Fatal("deleteSandbox(500) = nil, want error")
	}
}

func TestK8sClientInspectSandboxNodeHealthErrors(t *testing.T) {
	ctx := context.Background()
	var nodeStatus int
	var nodeReady string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.Contains(r.URL.Path, "/sandboxes/"):
			_ = json.NewEncoder(w).Encode(sandboxCR{
				Metadata: objectMeta{Name: SandboxName("t1")},
				Status: sandboxStatus{
					PodIPs:     []string{"10.0.0.1:9090"},
					NodeName:   "node-1",
					Conditions: []condition{{Type: "Ready", Status: "True"}},
				},
			})
		case r.URL.Path == "/api/v1/namespaces/anyagent/pods":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"metadata": map[string]any{"name": "pod-1", "uid": "uid-1"},
					"spec":     map[string]any{"nodeName": "node-1"},
					"status": map[string]any{
						"phase":      "Running",
						"conditions": []map[string]any{{"type": "Ready", "status": "True"}},
						"containerStatuses": []map[string]any{{
							"name": "worker", "ready": true, "containerID": "containerd://cid-1",
						}},
					},
				}},
			})
		case r.URL.Path == "/api/v1/nodes/node-1":
			w.WriteHeader(nodeStatus)
			if nodeStatus == http.StatusOK {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"metadata": map[string]any{"name": "node-1"},
					"status": map[string]any{
						"conditions": []map[string]any{{"type": "Ready", "status": nodeReady}},
					},
				})
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	client, err := NewK8sClient(K8sConfig{APIServer: srv.URL, Namespace: "anyagent"})
	if err != nil {
		t.Fatal(err)
	}

	// Node 404 must report Healthy=false with "node not found" reason (never Healthy=true).
	nodeStatus = http.StatusNotFound
	snap, err := client.InspectSandbox(ctx, "t1")
	if err != nil {
		t.Fatalf("InspectSandbox(node 404) err = %v, want nil", err)
	}
	if snap.Healthy || !strings.Contains(snap.Reason, "node not found") {
		t.Fatalf("InspectSandbox(node 404) = %+v, want Healthy=false reason containing 'node not found'", snap)
	}

	// Node 403/500 must propagate API error instead of silently reporting Healthy=true.
	nodeStatus = http.StatusForbidden
	if _, err := client.InspectSandbox(ctx, "t1"); err == nil {
		t.Fatal("InspectSandbox(node 403) err = nil, want error")
	}

	// Node NotReady reports Healthy=false.
	nodeStatus = http.StatusOK
	nodeReady = "False"
	snap, err = client.InspectSandbox(ctx, "t1")
	if err != nil || snap.Healthy || !strings.Contains(snap.Reason, "node not ready") {
		t.Fatalf("InspectSandbox(node NotReady) = (%+v, %v), want Healthy=false 'node not ready'", snap, err)
	}

	// Node Ready reports Healthy=true.
	nodeReady = "True"
	snap, err = client.InspectSandbox(ctx, "t1")
	if err != nil || !snap.Healthy {
		t.Fatalf("InspectSandbox(node Ready) = (%+v, %v), want Healthy=true", snap, err)
	}
}
