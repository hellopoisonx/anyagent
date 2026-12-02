package web

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/global"
	lognoop "go.opentelemetry.io/otel/log/noop"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
	"go.uber.org/zap/zapcore"

	"anyagent/pkg/ai/aitest"
	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/telemetry/otelinit"
	"anyagent/pkg/worker"
)

func TestZeroRawContentInLogsAndFullPayloadsInGrafanaOTel(t *testing.T) {
	registerTestTool()

	const (
		apiKeySentinel   = "SECRET_API_KEY_SENTINEL_991"
		promptSentinel   = "RAW_USER_PROMPT_SENTINEL_992"
		toolArgSentinel  = "RAW_TOOL_ARG_SENTINEL_993"
		respTextSentinel = "RAW_ASSISTANT_RESP_SENTINEL_994"
		errBodySentinel  = "RAW_UPSTREAM_ERR_BODY_SENTINEL_995"
	)

	var localLogBuf syncBuffer
	logs.Init(logs.WithOutput(&localLogBuf), logs.WithLevel(zapcore.DebugLevel), logs.WithJSON())
	t.Cleanup(func() { logs.Init(logs.WithOutput(io.Discard)) })

	spanExp := tracetest.NewInMemoryExporter()
	logExp := &inMemoryLogExporter{}
	shutdown, enabled, err := otelinit.Init(context.Background(), otelinit.Config{
		ServiceName:   "anyagent-privacy-test",
		TraceExporter: spanExp,
		LogExporter:   logExp,
	})
	if err != nil || !enabled {
		t.Fatalf("telemetry.Init: enabled=%v err=%v", enabled, err)
	}
	t.Cleanup(func() {
		_ = shutdown(context.Background())
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		global.SetLoggerProvider(lognoop.NewLoggerProvider())
	})

	turn1 := aitest.ToolCallTurn("thinking-secret-step", "call_priv_1", "echo", map[string]string{"text": toolArgSentinel})
	turn2 := textTurn("Final: ", respTextSentinel)

	reqNum := 0
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		reqNum++
		switch reqNum {
		case 1:
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(turn1))
		case 2:
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte(turn2))
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"` + errBodySentinel + `","type":"invalid_request_error","code":"bad_input"}}`))
		}
	}))
	defer provider.Close()

	buses := bus.NewManager()
	defer buses.Close()
	worker.AttachManager(buses)
	httpSrv := httptest.NewServer(New(buses, WithInsecureNoAuth()).Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 15 * time.Second}

	create := postJSON(t, client, httpSrv.URL+"/api/agents", map[string]any{
		"tenantID": "tenant-priv",
		"adapter":  "openai",
		"model":    "gpt-test",
		"apiKey":   apiKeySentinel,
		"baseURL":  provider.URL,
	})
	if create.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(create.Body)
		t.Fatalf("create agent: status %d body %s", create.StatusCode, body)
	}
	if create.Header.Get("X-Trace-ID") == "" {
		t.Fatal("expected X-Trace-ID response header on create")
	}
	var created struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(create.Body).Decode(&created)
	create.Body.Close()

	run1 := postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/runs", map[string]string{
		"input": promptSentinel,
	})
	if run1.StatusCode != http.StatusOK {
		t.Fatalf("run1 status = %d", run1.StatusCode)
	}
	_ = sseEvents(t, run1)
	run1.Body.Close()

	run2 := postJSON(t, client, httpSrv.URL+"/api/agents/"+created.ID+"/runs", map[string]string{
		"input": "trigger upstream error",
	})
	if run2.StatusCode != http.StatusOK {
		t.Fatalf("run2 status = %d", run2.StatusCode)
	}
	_ = sseEvents(t, run2)
	run2.Body.Close()

	localLogs := localLogBuf.String()
	for _, forbidden := range []string{
		apiKeySentinel,
		promptSentinel,
		toolArgSentinel,
		respTextSentinel,
		errBodySentinel,
		"thinking-secret-step",
		"ReAct coding agent",
	} {
		if strings.Contains(localLogs, forbidden) {
			t.Fatalf("raw content %q leaked into local zap logs:\n%s", forbidden, localLogs)
		}
	}
	if !strings.Contains(localLogs, "http: request completed") || !strings.Contains(localLogs, "loop: run completed") {
		t.Fatalf("expected structured operational logs in local output, got:\n%s", localLogs)
	}

	var sawContext, sawReq, sawRespOK, sawRespErr, sawTool bool
	for _, r := range logExp.snapshot() {
		attrs := make(map[string]string)
		r.WalkAttributes(func(kv otellog.KeyValue) bool {
			attrs[kv.Key] = kv.Value.String()
			return true
		})
		body := r.Body().AsString()
		if strings.Contains(body, apiKeySentinel) {
			t.Fatalf("OTel record leaked API key: %s", body)
		}
		switch attrs["anyagent.log_kind"] {
		case "raw_context":
			if strings.Contains(body, promptSentinel) {
				sawContext = true
			}
		case "raw_request_payload":
			if strings.Contains(body, promptSentinel) {
				sawReq = true
			}
		case "raw_response_payload":
			if strings.Contains(body, respTextSentinel) {
				sawRespOK = true
			}
			if strings.Contains(body, errBodySentinel) {
				sawRespErr = true
			}
		case "raw_tool_payload":
			if strings.Contains(body, toolArgSentinel) {
				sawTool = true
			}
		}
	}
	if !sawContext || !sawReq || !sawRespOK || !sawRespErr || !sawTool {
		t.Fatalf("missing OTel Grafana payload records: ctx=%v req=%v respOK=%v respErr=%v tool=%v",
			sawContext, sawReq, sawRespOK, sawRespErr, sawTool)
	}
}

func TestGovernanceProbesLimitsRecoveryAndGracefulDrain(t *testing.T) {
	registerTestTool()

	var logBuf syncBuffer
	logs.Init(logs.WithOutput(&logBuf), WithTestQuietLevel())
	t.Cleanup(func() { logs.Init(logs.WithOutput(io.Discard)) })

	readyErr := error(nil)
	buses := bus.NewManager()
	defer buses.Close()
	worker.AttachManager(buses)

	srv := New(buses,
		WithInsecureNoAuth(),
		WithMaxBodyBytes(256),
		WithRateLimit(1, 2),
		WithReadinessCheck(func(context.Context) error { return readyErr }),
	)
	srv.Routes().GET("/test-panic", func(*gin.Context) {
		panic("simulatedboom")
	})

	httpSrv := httptest.NewServer(srv.Routes())
	defer httpSrv.Close()
	client := &http.Client{Timeout: 5 * time.Second}

	if resp, err := client.Get(httpSrv.URL + "/healthz"); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("/healthz = %v, %v", resp, err)
	} else {
		resp.Body.Close()
	}
	if resp, err := client.Get(httpSrv.URL + "/readyz"); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("/readyz = %v, %v", resp, err)
	} else {
		resp.Body.Close()
	}

	readyErr = errors.New("etcd unreachable")
	if resp, err := client.Get(httpSrv.URL + "/readyz"); err != nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz when unhealthy = %v, %v", resp, err)
	} else {
		resp.Body.Close()
	}
	readyErr = nil

	panicReq, _ := http.NewRequest(http.MethodGet, httpSrv.URL+"/test-panic", nil)
	panicReq.Header.Set("Authorization", "Bearer SECRET_BEARER_DO_NOT_LOG")
	panicReq.Header.Set(bus.HeaderTenantID, "t-panic")
	panicResp, err := client.Do(panicReq)
	if err != nil || panicResp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("panic route = %v, %v", panicResp, err)
	}
	panicResp.Body.Close()
	if strings.Contains(logBuf.String(), "SECRET_BEARER_DO_NOT_LOG") {
		t.Fatalf("panic recovery leaked Authorization header to logs:\n%s", logBuf.String())
	}

	bigReq, _ := http.NewRequest(http.MethodPost, httpSrv.URL+"/api/agents", strings.NewReader(`{"padding":"`+strings.Repeat("x", 512)+`"}`))
	bigReq.Header.Set("Content-Type", "application/json")
	bigReq.Header.Set(bus.HeaderTenantID, "t-size")
	bigResp, err := client.Do(bigReq)
	if err != nil || bigResp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized POST status = %v err = %v, want 413", bigResp, err)
	}
	bigResp.Body.Close()

	var saw429 bool
	for range 5 {
		req, _ := http.NewRequest(http.MethodGet, httpSrv.URL+"/api/agents", nil)
		req.Header.Set(bus.HeaderTenantID, "t-ratelimited")
		resp, reqErr := client.Do(req)
		if reqErr != nil {
			t.Fatalf("rate limit probe: %v", reqErr)
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusTooManyRequests {
			saw429 = true
			break
		}
	}
	if !saw429 {
		t.Fatal("expected 429 Too Many Requests when exceeding burst")
	}

	gate := make(chan struct{})
	hit := make(chan struct{}, 1)
	fake := &fakeProvider{
		script:  []string{textTurn("blocked")},
		gateIdx: 0,
		gate:    gate,
		hit:     hit,
	}
	fake.gateArmed.Store(true)
	provider := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer func() {
		close(gate)
		provider.Close()
	}()

	drainSrv := New(buses, WithInsecureNoAuth())
	drainHTTP := httptest.NewServer(drainSrv.Routes())
	defer drainHTTP.Close()

	create := postJSON(t, client, drainHTTP.URL+"/api/agents", map[string]any{
		"tenantID": "t-drain", "adapter": "openai", "model": "gpt-test", "apiKey": "k", "baseURL": provider.URL,
	})
	var ag struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(create.Body).Decode(&ag)
	create.Body.Close()

	sseDone := make(chan error, 1)
	go func() {
		resp, runErr := client.Post(drainHTTP.URL+"/api/agents/"+ag.ID+"/runs", "application/json", strings.NewReader(`{"input":"hold"}`))
		if runErr != nil {
			sseDone <- runErr
			return
		}
		_, _ = io.ReadAll(resp.Body)
		resp.Body.Close()
		sseDone <- nil
	}()

	<-hit
	_ = drainSrv.Close()

	if resp, err := client.Get(drainHTTP.URL + "/readyz"); err != nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("/readyz after Close = %v, %v, want 503", resp, err)
		resp.Body.Close()
	}

	select {
	case err := <-sseDone:
		if err != nil {
			t.Fatalf("SSE stream exit error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("active SSE stream did not drain promptly after Server.Close()")
	}
}
