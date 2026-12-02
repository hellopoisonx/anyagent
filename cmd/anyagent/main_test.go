package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/bus/buspb"
	"anyagent/pkg/bus/buspb/buspbconnect"
	"anyagent/pkg/config"
	"anyagent/pkg/sandbox"
	"anyagent/pkg/web"
)

func TestBuildBusServerOptionsEnforcesTokenHeaderAndCloseTenant(t *testing.T) {
	// Empty token without insecure opt-in must fail closed.
	if _, err := buildBusServerOptions("", false, false); err == nil {
		t.Fatal("buildBusServerOptions succeeded with empty token and allowInsecureNoAuth=false")
	}

	busOpts, err := buildBusServerOptions("secret-bus-token", false, false)
	if err != nil {
		t.Fatalf("buildBusServerOptions: %v", err)
	}

	mgr := bus.NewManager()
	defer mgr.Close()
	srv := httptest.NewServer(bus.NewHTTPHandler(mgr, busOpts...))
	defer srv.Close()

	client := buspbconnect.NewBusServiceClient(srv.Client(), srv.URL)
	ctx := context.Background()

	// Missing token -> Unauthenticated.
	req := connect.NewRequest(&buspb.PublishRequest{TenantId: "t1", Type: "test.ev", Payload: []byte(`{}`)})
	req.Header().Set(bus.HeaderTenantID, "t1")
	if _, err := client.Publish(ctx, req); connect.CodeOf(err) != connect.CodeUnauthenticated {
		t.Fatalf("Publish without token = %v, want CodeUnauthenticated", err)
	}

	// Valid token + mismatched tenant header -> PermissionDenied.
	req = connect.NewRequest(&buspb.PublishRequest{TenantId: "t2", Type: "test.ev", Payload: []byte(`{}`)})
	req.Header().Set("Authorization", "Bearer secret-bus-token")
	req.Header().Set(bus.HeaderTenantID, "t1")
	if _, err := client.Publish(ctx, req); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Publish with mismatched tenant = %v, want CodePermissionDenied", err)
	}

	// Valid token + missing tenant header -> PermissionDenied.
	req = connect.NewRequest(&buspb.PublishRequest{TenantId: "t1", Type: "test.ev", Payload: []byte(`{}`)})
	req.Header().Set("Authorization", "Bearer secret-bus-token")
	if _, err := client.Publish(ctx, req); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("Publish without tenant header = %v, want CodePermissionDenied", err)
	}

	// Valid token + matching tenant header -> Publish succeeds.
	req = connect.NewRequest(&buspb.PublishRequest{TenantId: "t1", Type: "test.ev", Payload: []byte(`{}`)})
	req.Header().Set("Authorization", "Bearer secret-bus-token")
	req.Header().Set(bus.HeaderTenantID, "t1")
	if _, err := client.Publish(ctx, req); err != nil {
		t.Fatalf("Publish authorized failed: %v", err)
	}

	// Valid token + matching tenant header on CloseTenant -> PermissionDenied when allowCloseTenant=false.
	closeReq := connect.NewRequest(&buspb.CloseTenantRequest{TenantId: "t1"})
	closeReq.Header().Set("Authorization", "Bearer secret-bus-token")
	closeReq.Header().Set(bus.HeaderTenantID, "t1")
	if _, err := client.CloseTenant(ctx, closeReq); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatalf("CloseTenant when disabled = %v, want CodePermissionDenied", err)
	}
}

func TestLoadConfigWebAuthModes(t *testing.T) {
	clearAuth := func(t *testing.T) {
		t.Setenv("ANYAGENT_WEB_AUTH_TOKENS", "")
		t.Setenv("ANYAGENT_WEB_AUTH_TOKEN", "")
		t.Setenv("ANYAGENT_WEB_ALLOW_INSECURE_NO_AUTH", "")
	}

	t.Run("fail closed by default", func(t *testing.T) {
		clearAuth(t)
		if _, err := loadConfig(); err == nil {
			t.Fatal("loadConfig succeeded without web auth config")
		}
	})

	t.Run("insecure opt-in", func(t *testing.T) {
		clearAuth(t)
		t.Setenv("ANYAGENT_WEB_ALLOW_INSECURE_NO_AUTH", "1")
		cfg, err := loadConfig()
		if err != nil {
			t.Fatalf("loadConfig: %v", err)
		}
		mgr := bus.NewManager()
		defer mgr.Close()
		srv := httptest.NewServer(web.New(mgr, cfg.webOptions()...).Routes())
		defer srv.Close()
		resp, err := http.Get(srv.URL + "/api/agents")
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /api/agents = %v, %v, want 200", resp, err)
		}
		resp.Body.Close()
	})

	t.Run("token-to-tenant map", func(t *testing.T) {
		clearAuth(t)
		t.Setenv("ANYAGENT_WEB_AUTH_TOKENS", "tok-a=tenant-a,tok-admin=*")
		cfg, err := loadConfig()
		if err != nil {
			t.Fatalf("loadConfig: %v", err)
		}
		mgr := bus.NewManager()
		defer mgr.Close()
		srv := httptest.NewServer(web.New(mgr, cfg.webOptions()...).Routes())
		defer srv.Close()

		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/agents", nil)
		req.Header.Set("Authorization", "Bearer tok-a")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("GET with tok-a = %v, %v, want 200", resp, err)
		}
		resp.Body.Close()

		badReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/agents", nil)
		badReq.Header.Set("Authorization", "Bearer tok-a")
		badReq.Header.Set(bus.HeaderTenantID, "tenant-b")
		badResp, err := http.DefaultClient.Do(badReq)
		if err != nil || badResp.StatusCode != http.StatusForbidden {
			t.Fatalf("GET with mismatched header = %v, %v, want 403", badResp, err)
		}
		badResp.Body.Close()
	})

	t.Run("static single bearer token", func(t *testing.T) {
		clearAuth(t)
		t.Setenv("ANYAGENT_WEB_AUTH_TOKEN", "static-secret")
		cfg, err := loadConfig()
		if err != nil {
			t.Fatalf("loadConfig: %v", err)
		}
		mgr := bus.NewManager()
		defer mgr.Close()
		srv := httptest.NewServer(web.New(mgr, cfg.webOptions()...).Routes())
		defer srv.Close()

		// No token -> 401.
		resp, err := http.Get(srv.URL + "/api/agents")
		if err != nil || resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("GET without token = %v, %v, want 401", resp, err)
		}
		resp.Body.Close()

		// Valid static token -> 200.
		req, _ := http.NewRequest(http.MethodGet, srv.URL+"/api/agents", nil)
		req.Header.Set("Authorization", "Bearer static-secret")
		req.Header.Set(bus.HeaderTenantID, "custom-tenant")
		resp, err = http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("GET with static token = %v, %v, want 200", resp, err)
		}
		resp.Body.Close()
	})
}

func TestLoadConfigValidationErrors(t *testing.T) {
	base := func(t *testing.T) {
		t.Setenv("ANYAGENT_WEB_ALLOW_INSECURE_NO_AUTH", "1")
		t.Setenv("ANYAGENT_WEB_AUTH_TOKENS", "")
		t.Setenv("ANYAGENT_WEB_AUTH_TOKEN", "")
		t.Setenv("ANYAGENT_BUS_LISTEN", "")
		t.Setenv("ANYAGENT_BUS_ADDR", "")
		t.Setenv("ANYAGENT_SANDBOX_MODE", "")
		t.Setenv("ANYAGENT_NODE_AGENT_PORT", "")
		t.Setenv("ANYAGENT_RATE_LIMIT_RPS", "")
		t.Setenv("ANYAGENT_RATE_LIMIT_BURST", "")
		t.Setenv("ANYAGENT_K8S_WARM_POOL", "")
		t.Setenv("ANYAGENT_RESTORE_STRATEGY", "")
		t.Setenv("ANYAGENT_BUS_ALLOW_INSECURE_NO_AUTH", "")
		t.Setenv("ANYAGENT_BUS_ALLOW_CLOSE_TENANT", "")
	}

	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{name: "port zero", env: map[string]string{"ANYAGENT_NODE_AGENT_PORT": "0"}, want: "between 1 and 65535"},
		{name: "port non-numeric", env: map[string]string{"ANYAGENT_NODE_AGENT_PORT": "abc"}, want: "ANYAGENT_NODE_AGENT_PORT"},
		{name: "rps negative", env: map[string]string{"ANYAGENT_RATE_LIMIT_RPS": "-1"}, want: "finite and >= 0"},
		{name: "rps NaN", env: map[string]string{"ANYAGENT_RATE_LIMIT_RPS": "NaN"}, want: "finite and >= 0"},
		{name: "rps Inf", env: map[string]string{"ANYAGENT_RATE_LIMIT_RPS": "+Inf"}, want: "finite and >= 0"},
		{name: "burst negative", env: map[string]string{"ANYAGENT_RATE_LIMIT_RPS": "10", "ANYAGENT_RATE_LIMIT_BURST": "-5"}, want: "must be >= 0"},
		{name: "bad restore strategy", env: map[string]string{"ANYAGENT_RESTORE_STRATEGY": "bogus"}, want: "ANYAGENT_RESTORE_STRATEGY"},
		{name: "shim with warm pool", env: map[string]string{"ANYAGENT_K8S_WARM_POOL": "pool", "ANYAGENT_RESTORE_STRATEGY": "shim"}, want: "incompatible"},
		{name: "bad bool", env: map[string]string{"ANYAGENT_BUS_ALLOW_CLOSE_TENANT": "maybe"}, want: "ANYAGENT_BUS_ALLOW_CLOSE_TENANT"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			_, err := loadConfig()
			if err == nil {
				t.Fatalf("loadConfig succeeded, want error containing %q", tc.want)
			}
			if strings.Contains(err.Error(), "%!w") || strings.Contains(err.Error(), "<nil>") {
				t.Fatalf("loadConfig error formatted nil verb: %q", err.Error())
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("loadConfig error = %q, want substring %q", err.Error(), tc.want)
			}
		})
	}
}

func TestConfigAttachManagerDoesNotDeadlockOnFirstTenant(t *testing.T) {
	buses := bus.NewManager()
	defer buses.Close()
	cfgMgr, err := config.NewManager(config.Options{
		Endpoints: []string{"127.0.0.1:1"},
		Interval:  time.Hour,
		Logger:    zap.NewNop(),
	})
	if err != nil {
		t.Fatalf("config.NewManager: %v", err)
	}
	defer cfgMgr.Close()
	cfgMgr.AttachManager(buses)

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = buses.Bus("tenant-nodeadlock")
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("buses.Bus deadlocked inside config.Manager OnTenant hook")
	}
}

func TestInitRuntimeNoneModeAndOtelWorkerEnv(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://otel:4318")
	t.Setenv("OTEL_SERVICE_NAME", "anyagent")
	envs := otelWorkerEnv()
	foundEndpoint, foundSvc := false, false
	for _, e := range envs {
		if e.Name == "OTEL_EXPORTER_OTLP_ENDPOINT" && e.Value == "http://otel:4318" {
			foundEndpoint = true
		}
		if e.Name == "OTEL_SERVICE_NAME" && e.Value == "anyagent-worker" {
			foundSvc = true
		}
	}
	if !foundEndpoint || !foundSvc {
		t.Fatalf("otelWorkerEnv() = %+v, want endpoint + overridden worker service name", envs)
	}

	buses := bus.NewManager()
	defer buses.Close()
	rt, err := initRuntime(appConfig{sandboxMode: "none"}, buses, zap.NewNop())
	if err != nil {
		t.Fatalf("initRuntime(none): %v", err)
	}
	rt.Close()

	var r sandbox.Restorer = newCheckpointRestorer(nil, nil, false)
	spec, fin, err := r.Prepare(context.Background(), "t1", "node-a", 2)
	if err != nil || spec != nil || fin != nil {
		t.Fatalf("Prepare(useShim=false) = (%v, finNonNil=%t, %v), want (nil, false, nil)", spec, fin != nil, err)
	}
}
