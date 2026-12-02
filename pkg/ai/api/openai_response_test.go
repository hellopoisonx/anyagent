package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	openai "github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/responses"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/global"
	lognoop "go.opentelemetry.io/otel/log/noop"
	sdklog "go.opentelemetry.io/otel/sdk/log"

	"anyagent/pkg/ai"
)

type memLogExporter struct {
	mu      sync.Mutex
	records []sdklog.Record
}

func (e *memLogExporter) Export(_ context.Context, records []sdklog.Record) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, r := range records {
		e.records = append(e.records, r.Clone())
	}
	return nil
}

func (e *memLogExporter) Shutdown(context.Context) error   { return nil }
func (e *memLogExporter) ForceFlush(context.Context) error { return nil }

func (e *memLogExporter) snapshot() []sdklog.Record {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]sdklog.Record, len(e.records))
	copy(out, e.records)
	return out
}

// TestInputItemMapsNotificationRole: the agent-side notification role has
// no wire counterpart; it rides as a user message so providers never see
// a trailing tool_result without a following user turn.
func TestInputItemMapsNotificationRole(t *testing.T) {
	item, err := inputItem(ai.Message{Role: ai.RoleNotification, Content: "done"})
	if err != nil {
		t.Fatalf("inputItem(notification): %v", err)
	}
	if item.OfMessage == nil {
		t.Fatalf("notification mapped to %T, want a message item", item)
	}
	if got := item.OfMessage.Role; got != responses.EasyInputMessageRoleUser {
		t.Errorf("wire role = %q, want %q", got, responses.EasyInputMessageRoleUser)
	}
	if item.OfMessage.Content.OfString.Value != "done" {
		t.Errorf("content = %q, want %q", item.OfMessage.Content.OfString.Value, "done")
	}

	for _, role := range []ai.Role{ai.RoleSystem, ai.RoleDeveloper, ai.RoleUser, ai.RoleAssistant} {
		item, err := inputItem(ai.Message{Role: role, Content: "x"})
		if err != nil {
			t.Fatalf("inputItem(%q): %v", role, err)
		}
		if got := item.OfMessage.Role; got != responses.EasyInputMessageRole(role) {
			t.Errorf("role %q mapped to wire role %q, want identity", role, got)
		}
	}
}

func TestNilInputReturnsError(t *testing.T) {
	if _, err := inputItem(nil); err == nil || !strings.Contains(err.Error(), "nil input") {
		t.Fatalf("inputItem(nil) err = %v, want nil input error", err)
	}

	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits++
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c := New("key", "gpt-test", ai.Options{BaseURL: srv.URL})
	inputs := []ai.Input{ai.Message{Role: ai.RoleUser, Content: "hi"}, nil}

	if _, err := c.Generate(context.Background(), inputs...); err == nil || !strings.Contains(err.Error(), "nil input at index 1") {
		t.Fatalf("Generate(nil input) err = %v, want nil input at index 1", err)
	}
	if _, err := c.GenerateStream(context.Background(), inputs...); err == nil || !strings.Contains(err.Error(), "nil input at index 1") {
		t.Fatalf("GenerateStream(nil input) err = %v, want nil input at index 1", err)
	}
	if hits != 0 {
		t.Fatalf("HTTP server hit %d times on nil input, want 0", hits)
	}
}

// TestBuildParamsAcceptsNotificationRole: buildParams validates roles before
// inputItem maps them, so RoleNotification must pass validation here — not
// only in inputItem — or async tool notifications fail the whole request.
func TestBuildParamsAcceptsNotificationRole(t *testing.T) {
	c := New("key", "deepseek-flash", ai.Options{})
	params, err := c.buildParams(
		ai.Message{Role: ai.RoleUser, Content: "hi"},
		ai.Message{Role: ai.RoleNotification, Content: "async tool done"},
	)
	if err != nil {
		t.Fatalf("buildParams: %v", err)
	}
	if len(params.Input.OfInputItemList) != 2 {
		t.Fatalf("items = %d, want 2", len(params.Input.OfInputItemList))
	}
	wire := params.Input.OfInputItemList[1]
	if wire.OfMessage == nil || wire.OfMessage.Role != responses.EasyInputMessageRoleUser {
		t.Errorf("notification item = %+v, want a user message item", wire)
	}
}

func TestBuildParamsItemsAndOptions(t *testing.T) {
	c := New("key", "gpt-test", ai.Options{
		Instructions: "be concise",
		Effort:       ai.EffortHigh,
		Tools: []ai.Tool{{
			Name:        "lookup",
			Description: "look up a key",
			Parameters:  map[string]any{"type": "object"},
		}},
	})
	params, err := c.buildParams(
		ai.Message{Role: ai.RoleUser, Content: "q"},
		ai.Reasoning{ID: "rs_1", Summary: "sum", Content: "cot", EncryptedContent: "enc"},
		ai.ToolCall{CallID: "c1", Name: "lookup", Arguments: `{"k":"v"}`},
		ai.ToolResult{CallID: "c1", Output: "ok"},
	)
	if err != nil {
		t.Fatalf("buildParams: %v", err)
	}
	if params.Instructions.Value != "be concise" {
		t.Errorf("instructions = %q, want be concise", params.Instructions.Value)
	}
	if string(params.Reasoning.Effort) != "high" {
		t.Errorf("effort = %q, want high", params.Reasoning.Effort)
	}
	if len(params.Tools) != 1 || params.Tools[0].OfFunction == nil || params.Tools[0].OfFunction.Name != "lookup" {
		t.Fatalf("unexpected tools: %+v", params.Tools)
	}
	items := params.Input.OfInputItemList
	if len(items) != 4 {
		t.Fatalf("items = %d, want 4", len(items))
	}
	if items[1].OfReasoning == nil || items[1].OfReasoning.ID != "rs_1" ||
		len(items[1].OfReasoning.Summary) != 1 || items[1].OfReasoning.Summary[0].Text != "sum" ||
		len(items[1].OfReasoning.Content) != 1 || items[1].OfReasoning.Content[0].Text != "cot" ||
		items[1].OfReasoning.EncryptedContent.Value != "enc" {
		t.Errorf("unexpected reasoning wire item: %+v", items[1].OfReasoning)
	}
	if items[2].OfFunctionCall == nil || items[2].OfFunctionCall.CallID != "c1" {
		t.Errorf("unexpected tool call item: %+v", items[2].OfFunctionCall)
	}
	if items[3].OfFunctionCallOutput == nil || items[3].OfFunctionCallOutput.CallID.Value != "c1" {
		t.Errorf("unexpected tool result item: %+v", items[3].OfFunctionCallOutput)
	}

	if _, err := c.buildParams(ai.Message{Role: ai.Role("bogus"), Content: "x"}); err == nil || !strings.Contains(err.Error(), `invalid role "bogus"`) {
		t.Errorf("invalid role err = %v, want invalid role error", err)
	}
}

func TestSanitizeAPIError(t *testing.T) {
	if got := sanitizeAPIError(nil); got != nil {
		t.Fatalf("sanitizeAPIError(nil) = %v, want nil", got)
	}
	plain := errors.New("network timeout")
	if got := sanitizeAPIError(plain); got != plain {
		t.Fatalf("sanitizeAPIError(non-api) = %v, want passthrough", got)
	}

	apiErr := &openai.Error{
		StatusCode: http.StatusBadRequest,
		Type:       "invalid_request_error",
		Code:       "invalid_value",
		Param:      "input",
		Message:    "secret prompt echo sk-live-999",
	}
	got := sanitizeAPIError(apiErr)
	if got.Error() != "provider HTTP 400 (type=invalid_request_error code=invalid_value param=input)" {
		t.Fatalf("sanitized = %q", got.Error())
	}
	if strings.Contains(got.Error(), "sk-live-999") || strings.Contains(got.Error(), "secret prompt") {
		t.Fatalf("sanitized error leaked raw message: %q", got.Error())
	}

	bare := &openai.Error{StatusCode: http.StatusBadGateway, Message: "upstream HTML dump"}
	if got := sanitizeAPIError(bare); got.Error() != "provider HTTP 502" {
		t.Fatalf("bare sanitized = %q, want provider HTTP 502", got.Error())
	}
}

func TestClientGenerateSuccessAndOutputs(t *testing.T) {
	var gotAuth string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"id": "resp_1",
			"object": "response",
			"status": "completed",
			"output": [
				{
					"id": "rs_1",
					"type": "reasoning",
					"summary": [{"type": "summary_text", "text": "short summary"}],
					"content": [{"type": "reasoning_text", "text": "chain of thought"}],
					"encrypted_content": "enc_blob"
				},
				{
					"id": "fc_1",
					"type": "function_call",
					"call_id": "call_1",
					"name": "lookup",
					"arguments": "{\"k\":\"v\"}"
				},
				{
					"id": "msg_1",
					"type": "message",
					"role": "assistant",
					"content": [{"type": "output_text", "text": "hello world"}]
				}
			]
		}`))
	}))
	defer srv.Close()

	c := New("test-key", "gpt-test", ai.Options{BaseURL: srv.URL, Instructions: "sys"})
	res, err := c.Generate(context.Background(), ai.Message{Role: ai.RoleUser, Content: "hi"})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if gotAuth != "Bearer test-key" {
		t.Errorf("Authorization = %q, want Bearer test-key", gotAuth)
	}
	if gotBody["model"] != "gpt-test" || gotBody["instructions"] != "sys" {
		t.Errorf("request body = %v", gotBody)
	}
	if res.Text != "hello world" {
		t.Errorf("Text = %q, want hello world", res.Text)
	}
	if len(res.Outputs) != 2 {
		t.Fatalf("Outputs len = %d, want 2: %#v", len(res.Outputs), res.Outputs)
	}
	rs, ok := res.Outputs[0].(ai.Reasoning)
	if !ok || rs.ID != "rs_1" || rs.Summary != "short summary" || rs.Content != "chain of thought" || rs.EncryptedContent != "enc_blob" {
		t.Errorf("output[0] = %#v", res.Outputs[0])
	}
	tc, ok := res.Outputs[1].(ai.ToolCall)
	if !ok || tc.CallID != "call_1" || tc.Name != "lookup" || tc.Arguments != `{"k":"v"}` {
		t.Errorf("output[1] = %#v", res.Outputs[1])
	}
}

func TestClientGenerateFailedStatusAndHTTPErrorSanitized(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") == "Bearer fail-status" {
			_, _ = w.Write([]byte(`{
				"id": "resp_fail",
				"object": "response",
				"status": "failed",
				"error": {"code": "rate_limit_exceeded", "message": "raw secret detail"}
			}`))
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"type":"auth_error","code":"invalid_api_key","message":"rejected sk-secret-123"}}`))
	}))
	defer srv.Close()

	cFailed := New("fail-status", "gpt-test", ai.Options{BaseURL: srv.URL})
	_, err := cFailed.Generate(context.Background(), ai.Message{Role: ai.RoleUser, Content: "hi"})
	if err == nil || !strings.Contains(err.Error(), "response failed (rate_limit_exceeded)") {
		t.Fatalf("failed status err = %v, want response failed (rate_limit_exceeded)", err)
	}
	if strings.Contains(err.Error(), "raw secret detail") {
		t.Fatalf("failed status leaked raw message: %v", err)
	}

	cAuth := New("bad-key", "gpt-test", ai.Options{BaseURL: srv.URL})
	_, err = cAuth.Generate(context.Background(), ai.Message{Role: ai.RoleUser, Content: "hi"})
	if err == nil || !strings.Contains(err.Error(), "provider HTTP 401") || !strings.Contains(err.Error(), "code=invalid_api_key") {
		t.Fatalf("HTTP 401 err = %v, want sanitized 401", err)
	}
	if strings.Contains(err.Error(), "sk-secret-123") {
		t.Fatalf("HTTP 401 leaked secret: %v", err)
	}
}

func TestOTelResponseBodyCapAndMiddlewareEmission(t *testing.T) {
	exp := &memLogExporter{}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(exp)))
	global.SetLoggerProvider(lp)
	t.Cleanup(func() {
		_ = lp.Shutdown(context.Background())
		global.SetLoggerProvider(lognoop.NewLoggerProvider())
	})

	// Oversized response body (> 220 KiB) must be capped and emitted exactly once
	// across EOF + Close.
	oversized := bytes.Repeat([]byte("a"), maxCapturedResponseBytes+4096)
	body := &otelResponseBody{
		ctx:    context.Background(),
		rc:     io.NopCloser(bytes.NewReader(oversized)),
		model:  "gpt-test",
		method: http.MethodPost,
		path:   "/v1/responses",
		host:   "example.test",
		status: http.StatusInternalServerError,
	}
	got, err := io.ReadAll(body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(got) != len(oversized) {
		t.Fatalf("caller read %d bytes, want full %d bytes", len(got), len(oversized))
	}
	// Closing after EOF must not emit a duplicate record.
	if err := body.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	recs := exp.snapshot()
	if len(recs) != 1 {
		t.Fatalf("emitted %d records, want 1", len(recs))
	}
	if len(recs[0].Body().AsString()) != maxCapturedResponseBytes {
		t.Fatalf("captured body len = %d, want cap %d", len(recs[0].Body().AsString()), maxCapturedResponseBytes)
	}
	if recs[0].Severity() != otellog.SeverityError {
		t.Errorf("severity for HTTP 500 = %v, want Error", recs[0].Severity())
	}
}

func TestResponsesAdapterValidateAndKeyFallback(t *testing.T) {
	t.Setenv("TEST_ADAPTER_KEY", "from-env")
	valErr := errors.New("bad option")
	a := ResponsesAdapter{
		AdapterID:      "custom",
		DefaultBaseURL: "https://example.test/v1",
		EnvKey:         "TEST_ADAPTER_KEY",
		Validate:       func(string, ai.Options) error { return valErr },
	}
	if a.ID() != "custom" || a.BaseURL() != "https://example.test/v1" {
		t.Fatalf("metadata mismatch: %q %q", a.ID(), a.BaseURL())
	}
	if got := a.APIKey("explicit"); got != "explicit" {
		t.Errorf("APIKey(explicit) = %q, want explicit", got)
	}
	if got := a.APIKey(""); got != "from-env" {
		t.Errorf("APIKey(empty) = %q, want from-env", got)
	}
	if _, err := a.Generate(context.Background(), "m", ai.Options{}, nil); !errors.Is(err, valErr) {
		t.Errorf("Generate validate err = %v, want %v", err, valErr)
	}
	if _, err := a.GenerateStream(context.Background(), "m", ai.Options{}, nil); !errors.Is(err, valErr) {
		t.Errorf("GenerateStream validate err = %v, want %v", err, valErr)
	}
}
