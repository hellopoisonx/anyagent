package aitest

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestSequenceAndStaticServers(t *testing.T) {
	static := NewStaticServer(t, "hello world")
	resp, err := http.Post(static.URL, "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("static POST: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !strings.Contains(string(raw), `"hello world"`) || !strings.Contains(string(raw), `"response.completed"`) {
		t.Fatalf("unexpected static body: %s", raw)
	}

	seq := NewSequenceServer(t,
		ToolCallTurn("think", "c1", "echo", map[string]any{"text": "hi"}),
		TextTurn("done", "!"),
	)
	for i := range 2 {
		r, err := http.Post(seq.URL, "application/json", strings.NewReader(`{"turn":`+string(rune('0'+i))+`}`))
		if err != nil {
			t.Fatalf("seq turn %d: %v", i, err)
		}
		b, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if r.StatusCode != http.StatusOK {
			t.Fatalf("turn %d status=%d body=%s", i, r.StatusCode, b)
		}
	}
	if got := len(seq.Requests()); got != 2 {
		t.Fatalf("Requests len = %d, want 2", got)
	}
	// Extra turn returns 500.
	r, err := http.Post(seq.URL, "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("extra turn: %v", err)
	}
	r.Body.Close()
	if r.StatusCode != http.StatusInternalServerError {
		t.Fatalf("extra turn status = %d, want 500", r.StatusCode)
	}
}
