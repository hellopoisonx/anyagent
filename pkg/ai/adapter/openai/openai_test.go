package openai

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"anyagent/pkg/ai"
)

func TestOpenAIAdapterRegisteredAndOfflineRoundTrip(t *testing.T) {
	a, ok := ai.Lookup("openai")
	if !ok {
		t.Fatal("openai adapter not registered")
	}
	if a.BaseURL() != "https://api.openai.com/v1" {
		t.Errorf("BaseURL = %q", a.BaseURL())
	}
	if a.Models() != nil {
		t.Errorf("Models = %v, want nil", a.Models())
	}

	t.Setenv("OPENAI_API_KEY", "env-openai-key")
	if got := a.APIKey(""); got != "env-openai-key" {
		t.Errorf("APIKey(empty) = %q, want env-openai-key", got)
	}
	if got := a.APIKey("explicit"); got != "explicit" {
		t.Errorf("APIKey(explicit) = %q, want explicit", got)
	}

	var authHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHeader = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"r1","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"pong"}]}]}`))
	}))
	defer srv.Close()

	res, err := a.Generate(context.Background(), "gpt-4o", ai.Options{BaseURL: srv.URL}, []ai.Input{
		ai.Message{Role: ai.RoleUser, Content: "ping"},
	})
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if authHeader != "Bearer env-openai-key" {
		t.Errorf("Authorization = %q, want Bearer env-openai-key", authHeader)
	}
	if res.Text != "pong" {
		t.Errorf("Text = %q, want pong", res.Text)
	}
}
