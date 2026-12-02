package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"anyagent/pkg/ai"
)

func sseServer(t *testing.T, events ...string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		for _, ev := range events {
			_, _ = fmt.Fprint(w, ev)
			if flusher != nil {
				flusher.Flush()
			}
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestGenerateStreamDeltasCompletedAndIdempotency(t *testing.T) {
	srv := sseServer(t,
		"event: response.reasoning_text.delta\ndata: {\"type\":\"response.reasoning_text.delta\",\"delta\":\"think \"}\n\n",
		"event: response.reasoning_summary_text.delta\ndata: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"sum\"}\n\n",
		"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hel\"}\n\n",
		"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"lo\"}\n\n",
		"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\",\"output\":[{\"type\":\"function_call\",\"call_id\":\"c1\",\"name\":\"ping\",\"arguments\":\"{}\"},{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"hello\"}]}]}}\n\n",
	)

	c := New("k", "gpt-test", ai.Options{BaseURL: srv.URL})
	st, err := c.GenerateStream(context.Background(), ai.Message{Role: ai.RoleUser, Content: "hi"})
	if err != nil {
		t.Fatalf("GenerateStream: %v", err)
	}
	defer func() { _ = st.Close() }()

	var events []ai.Event
	for st.Next() {
		events = append(events, st.Event())
	}
	if err := st.Err(); err != nil {
		t.Fatalf("stream Err = %v, want nil", err)
	}
	// Next must stay false once completed (idempotent).
	if st.Next() {
		t.Fatal("second Next() after completion returned true")
	}

	want := []ai.Event{
		{Kind: ai.EventReasoning, Delta: "think "},
		{Kind: ai.EventReasoning, Delta: "sum"},
		{Kind: ai.EventText, Delta: "hel"},
		{Kind: ai.EventText, Delta: "lo"},
	}
	if len(events) != len(want) {
		t.Fatalf("events = %+v, want %+v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Errorf("event[%d] = %+v, want %+v", i, events[i], want[i])
		}
	}

	res := st.Result()
	if res.Text != "hello" {
		t.Errorf("Result.Text = %q, want hello", res.Text)
	}
	if len(res.Outputs) != 1 {
		t.Fatalf("Result.Outputs = %#v, want 1 tool call", res.Outputs)
	}
	if tc, ok := res.Outputs[0].(ai.ToolCall); !ok || tc.CallID != "c1" || tc.Name != "ping" {
		t.Errorf("output[0] = %#v", res.Outputs[0])
	}
	// Close is safe to call more than once.
	if err := st.Close(); err != nil {
		t.Errorf("first Close: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
}

func TestGenerateStreamResponseFailedReturnsError(t *testing.T) {
	cases := []struct {
		name     string
		payload  string
		wantCode string
	}{
		{
			name:     "with_code",
			payload:  "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"r1\",\"status\":\"failed\",\"error\":{\"code\":\"server_error\",\"message\":\"secret upstream stack\"}}}\n\n",
			wantCode: "server_error",
		},
		{
			name:     "empty_code_fallback",
			payload:  "event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"r2\",\"status\":\"failed\",\"error\":{\"code\":\"\",\"message\":\"secret\"}}}\n\n",
			wantCode: "response_failed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := sseServer(t,
				"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n",
				tc.payload,
			)
			c := New("k", "gpt-test", ai.Options{BaseURL: srv.URL})
			st, err := c.GenerateStream(context.Background(), ai.Message{Role: ai.RoleUser, Content: "hi"})
			if err != nil {
				t.Fatalf("GenerateStream: %v", err)
			}
			defer func() { _ = st.Close() }()

			if !st.Next() || st.Event().Delta != "partial" {
				t.Fatalf("expected initial delta before failure")
			}
			if st.Next() {
				t.Fatalf("expected Next()=false on response.failed")
			}
			err = st.Err()
			if err == nil {
				t.Fatalf("Err() = nil, want error for response.failed")
			}
			if !strings.Contains(err.Error(), "response failed ("+tc.wantCode+")") {
				t.Errorf("Err() = %q, want code %q", err.Error(), tc.wantCode)
			}
			if strings.Contains(err.Error(), "secret") {
				t.Errorf("Err() leaked raw message: %q", err.Error())
			}
			// Idempotent after error.
			if st.Next() {
				t.Fatal("Next() returned true after error")
			}
		})
	}
}

func TestGenerateStreamIncompleteErrorAndPrematureEOF(t *testing.T) {
	t.Run("incomplete", func(t *testing.T) {
		srv := sseServer(t,
			"event: response.incomplete\ndata: {\"type\":\"response.incomplete\",\"response\":{\"id\":\"r1\",\"status\":\"incomplete\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"cut off\"}]}]}}\n\n",
		)
		c := New("k", "gpt-test", ai.Options{BaseURL: srv.URL})
		st, err := c.GenerateStream(context.Background(), ai.Message{Role: ai.RoleUser, Content: "hi"})
		if err != nil {
			t.Fatalf("GenerateStream: %v", err)
		}
		defer func() { _ = st.Close() }()
		if st.Next() {
			t.Fatalf("unexpected delta event: %+v", st.Event())
		}
		if err := st.Err(); err != nil {
			t.Fatalf("incomplete stream Err = %v, want nil", err)
		}
		if st.Result().Text != "cut off" {
			t.Errorf("Result.Text = %q, want cut off", st.Result().Text)
		}
	})

	t.Run("sse_error_event", func(t *testing.T) {
		srv := sseServer(t,
			"event: error\ndata: {\"type\":\"error\",\"code\":\"bad_gateway\",\"message\":\"secret\"}\n\n",
		)
		c := New("k", "gpt-test", ai.Options{BaseURL: srv.URL})
		st, err := c.GenerateStream(context.Background(), ai.Message{Role: ai.RoleUser, Content: "hi"})
		if err != nil {
			t.Fatalf("GenerateStream: %v", err)
		}
		defer func() { _ = st.Close() }()
		if st.Next() {
			t.Fatal("expected Next()=false on error event")
		}
		if err := st.Err(); err == nil || !strings.Contains(err.Error(), "upstream error (bad_gateway)") {
			t.Fatalf("Err() = %v, want upstream error (bad_gateway)", err)
		}
	})

	t.Run("sse_error_empty_code", func(t *testing.T) {
		srv := sseServer(t,
			"event: error\ndata: {\"type\":\"error\",\"code\":\"\",\"message\":\"secret\"}\n\n",
		)
		c := New("k", "gpt-test", ai.Options{BaseURL: srv.URL})
		st, err := c.GenerateStream(context.Background(), ai.Message{Role: ai.RoleUser, Content: "hi"})
		if err != nil {
			t.Fatalf("GenerateStream: %v", err)
		}
		defer func() { _ = st.Close() }()
		if st.Next() {
			t.Fatal("expected Next()=false on error event")
		}
		if err := st.Err(); err == nil || !strings.Contains(err.Error(), "upstream error (stream_error)") {
			t.Fatalf("Err() = %v, want upstream error (stream_error)", err)
		}
	})

	t.Run("premature_eof", func(t *testing.T) {
		srv := sseServer(t,
			"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
		)
		c := New("k", "gpt-test", ai.Options{BaseURL: srv.URL})
		st, err := c.GenerateStream(context.Background(), ai.Message{Role: ai.RoleUser, Content: "hi"})
		if err != nil {
			t.Fatalf("GenerateStream: %v", err)
		}
		defer func() { _ = st.Close() }()
		if !st.Next() || st.Event().Delta != "hi" {
			t.Fatal("expected delta before EOF")
		}
		if st.Next() {
			t.Fatal("expected Next()=false on EOF")
		}
		if err := st.Err(); err == nil || !strings.Contains(err.Error(), "ended without a terminal event") {
			t.Fatalf("Err() = %v, want ended without a terminal event", err)
		}
	})

	t.Run("http_error_sanitized", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"type":"rate_limit_error","code":"rate_limit","message":"quota secret"}}`))
		}))
		defer srv.Close()
		c := New("k", "gpt-test", ai.Options{BaseURL: srv.URL})
		st, err := c.GenerateStream(context.Background(), ai.Message{Role: ai.RoleUser, Content: "hi"})
		if err != nil {
			t.Fatalf("GenerateStream: %v", err)
		}
		defer func() { _ = st.Close() }()
		if st.Next() {
			t.Fatal("expected Next()=false on HTTP 429")
		}
		err = st.Err()
		if err == nil || !strings.Contains(err.Error(), "provider HTTP 429") {
			t.Fatalf("Err() = %v, want sanitized HTTP 429", err)
		}
		if strings.Contains(err.Error(), "quota secret") {
			t.Fatalf("Err() leaked secret: %v", err)
		}
	})

	t.Run("invalid_role_fails_fast", func(t *testing.T) {
		c := New("k", "gpt-test", ai.Options{BaseURL: "http://127.0.0.1:1"})
		if _, err := c.GenerateStream(context.Background(), ai.Message{Role: ai.Role("invalid")}); err == nil {
			t.Fatal("expected fast error on invalid role")
		}
	})
}
