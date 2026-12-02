package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"go.uber.org/zap"
)

func TestLoadNodeAgentEnv(t *testing.T) {
	t.Run("missing filer URL fails", func(t *testing.T) {
		if _, err := loadNodeAgentEnv(func(string) string { return "" }); err == nil {
			t.Fatal("expected error when ANYAGENT_SEAWEEDFS_FILER_URL is empty")
		}
	})

	t.Run("invalid allow insecure bool fails", func(t *testing.T) {
		env := map[string]string{
			"ANYAGENT_SEAWEEDFS_FILER_URL":               "http://filer:8888",
			"ANYAGENT_NODE_AGENT_ALLOW_INSECURE_NO_AUTH": "not-a-bool",
		}
		if _, err := loadNodeAgentEnv(func(k string) string { return env[k] }); err == nil {
			t.Fatal("expected error for invalid ANYAGENT_NODE_AGENT_ALLOW_INSECURE_NO_AUTH")
		}
	})

	t.Run("defaults and trimmed overrides", func(t *testing.T) {
		env := map[string]string{
			"ANYAGENT_SEAWEEDFS_FILER_URL": "  http://filer:8888  ",
			"ANYAGENT_NODE_AGENT_TOKEN":    "  secret-tok  ",
		}
		cfg, err := loadNodeAgentEnv(func(k string) string { return env[k] })
		if err != nil {
			t.Fatalf("loadNodeAgentEnv: %v", err)
		}
		if cfg.filerURL != "http://filer:8888" {
			t.Fatalf("filerURL = %q, want http://filer:8888", cfg.filerURL)
		}
		if cfg.authToken != "secret-tok" {
			t.Fatalf("authToken = %q, want secret-tok", cfg.authToken)
		}
		if cfg.runscRoot != "/run/containerd/runsc/k8s.io" {
			t.Fatalf("runscRoot = %q", cfg.runscRoot)
		}
		if cfg.listenAddr != ":9091" {
			t.Fatalf("listenAddr = %q, want :9091", cfg.listenAddr)
		}
	})
}

func TestBuildNodeAgentServerAuth(t *testing.T) {
	base := func(tok string, insecure bool) nodeAgentEnv {
		return nodeAgentEnv{
			filerURL:       "http://127.0.0.1:8888",
			seaweedPrefix:  "/checkpoints",
			runscBin:       "runsc",
			runscRoot:      "/run/containerd/runsc/k8s.io",
			bundleRoot:     t.TempDir(),
			kubeletPodsDir: t.TempDir(),
			stageRoot:      t.TempDir(),
			workspaceVol:   "workspace",
			listenAddr:     ":0",
			authToken:      tok,
			allowInsecure:  insecure,
		}
	}

	if _, err := buildNodeAgentServer(base("", false), zap.NewNop()); err == nil {
		t.Fatal("expected fail-closed error when auth token is empty and allowInsecure is false")
	}

	srv, err := buildNodeAgentServer(base("tok-123", false), zap.NewNop())
	if err != nil {
		t.Fatalf("buildNodeAgentServer with token: %v", err)
	}
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/checkpoint", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /v1/checkpoint status = %d, want 401", rec.Code)
	}

	healthRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(healthRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if healthRec.Code != http.StatusOK {
		t.Fatalf("/healthz status = %d, want 200", healthRec.Code)
	}
}
