package deepseek

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"anyagent/pkg/ai"
)

func TestDeepSeekAdapterCatalogAndAPIKey(t *testing.T) {
	a, ok := ai.Lookup("deepseek")
	if !ok {
		t.Fatal("deepseek adapter not registered")
	}
	if a.BaseURL() != "https://api.deepseek.com" {
		t.Errorf("BaseURL = %q", a.BaseURL())
	}
	ms := a.Models()
	if len(ms) != 2 || ms[0].ID != "deepseek-flash" || ms[1].ID != "deepseek-v4-pro" {
		t.Fatalf("unexpected Models: %+v", ms)
	}

	t.Setenv("DEEPSEEK_API_KEY", "env-ds-key")
	if got := a.APIKey(""); got != "env-ds-key" {
		t.Errorf("APIKey(empty) = %q, want env-ds-key", got)
	}
	if got := a.APIKey("override"); got != "override" {
		t.Errorf("APIKey(override) = %q, want override", got)
	}
}

func TestCheckEffortMatrix(t *testing.T) {
	cases := []struct {
		model   string
		effort  ai.Effort
		wantErr bool
	}{
		{"deepseek-flash", "", false},
		{"deepseek-flash", ai.EffortNone, false},
		{"deepseek-flash", ai.EffortLow, false},
		{"deepseek-flash", ai.EffortHigh, false},
		{"deepseek-flash", EffortXHigh, false},
		{"deepseek-flash", EffortUltra, false},
		{"deepseek-v4-pro", ai.EffortMax, false},
		{"deepseek-flash", ai.Effort("turbo"), true},
		{"deepseek-v4-pro", ai.Effort("invalid"), true},
		// Unknown models are not in the static catalog and pass through untouched.
		{"deepseek-future", ai.Effort("turbo"), false},
	}
	for _, tc := range cases {
		err := checkEffort(tc.model, tc.effort)
		if (err != nil) != tc.wantErr {
			t.Errorf("checkEffort(%q, %q) err=%v, wantErr=%v", tc.model, tc.effort, err, tc.wantErr)
		}
	}
}

func TestDeepSeekAdapterRejectsBadEffortBeforeHTTPAndStreamsOK(t *testing.T) {
	a, _ := ai.Lookup("deepseek")
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits++
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\n"))
		_, _ = w.Write([]byte("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}]}}\n\n"))
	}))
	defer srv.Close()

	badOpts := ai.Options{APIKey: "k", BaseURL: srv.URL, Effort: ai.Effort("unsupported")}
	if _, err := a.Generate(context.Background(), "deepseek-flash", badOpts, nil); err == nil || !strings.Contains(err.Error(), "does not support effort") {
		t.Fatalf("Generate bad effort err = %v", err)
	}
	if _, err := a.GenerateStream(context.Background(), "deepseek-flash", badOpts, nil); err == nil || !strings.Contains(err.Error(), "does not support effort") {
		t.Fatalf("GenerateStream bad effort err = %v", err)
	}
	if hits != 0 {
		t.Fatalf("HTTP server hit %d times on invalid effort, want 0", hits)
	}

	st, err := a.GenerateStream(context.Background(), "deepseek-flash", ai.Options{
		APIKey:  "k",
		BaseURL: srv.URL,
		Effort:  EffortUltra,
	}, []ai.Input{ai.Message{Role: ai.RoleUser, Content: "hi"}})
	if err != nil {
		t.Fatalf("GenerateStream valid effort: %v", err)
	}
	defer func() { _ = st.Close() }()
	var text strings.Builder
	for st.Next() {
		text.WriteString(st.Event().Delta)
	}
	if st.Err() != nil {
		t.Fatalf("stream Err: %v", st.Err())
	}
	if text.String() != "ok" || st.Result().Text != "ok" {
		t.Errorf("got delta=%q result=%q, want ok", text.String(), st.Result().Text)
	}
}
