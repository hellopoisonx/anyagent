package web

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"anyagent/pkg/bus"
	"anyagent/pkg/worker"
)

func newWorkerBuses(t *testing.T) *bus.Manager {
	t.Helper()
	buses := bus.NewManager()
	worker.AttachManager(buses)
	t.Cleanup(func() { _ = buses.Close() })
	return buses
}

func TestWebDecoupledOverRemoteGRPCBus(t *testing.T) {
	registerTestTool()

	fake := &fakeProvider{script: []string{textTurn("from remote worker")}}
	provider := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer provider.Close()

	// Backend "worker" process owns the bus server and worker runtime.
	backendMgr := bus.NewManager()
	defer backendMgr.Close()
	worker.AttachManager(backendMgr)

	ln, err := bus.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("bus.Listen: %v", err)
	}
	grpcSrv := bus.NewServer(backendMgr).HTTPServer(ln.Addr().String())
	go func() {
		if err := grpcSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("grpc Serve: %v", err)
		}
	}()
	defer grpcSrv.Close()

	// Frontend web server dials remote gRPC bus with local fallback disabled.
	webBuses, err := bus.DialRemoteManager(context.Background(), ln.Addr().String())
	if err != nil {
		t.Fatalf("DialRemoteManager: %v", err)
	}
	defer webBuses.Close()

	httpSrv := httptest.NewServer(New(webBuses, WithInsecureNoAuth()).Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 10 * time.Second}

	createResp := postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{
		"tenantID": "remote-tenant",
		"adapter":  "openai",
		"model":    "gpt-test",
		"apiKey":   "test",
		"baseURL":  provider.URL,
	})
	if createResp.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d, want 201", createResp.StatusCode)
	}
	var created struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(createResp.Body).Decode(&created)
	createResp.Body.Close()

	runResp, err := client.Post(httpSrv.URL+"/api/agents/"+created.ID+"/runs",
		"application/json", strings.NewReader(`{"input":"ping remote"}`))
	if err != nil {
		t.Fatalf("POST /runs: %v", err)
	}
	defer runResp.Body.Close()

	events := sseEvents(t, runResp)
	var done string
	for _, ev := range events {
		if ev["type"] == "done" {
			done, _ = ev["output"].(string)
		}
	}
	if done != "from remote worker" {
		t.Fatalf("done output = %q, want %q", done, "from remote worker")
	}
}
