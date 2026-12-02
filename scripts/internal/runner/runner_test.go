package runner

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"anyagent/pkg/webproto"
)

func TestMakeNoteAndParseRunStream(t *testing.T) {
	p, err := MakeNote("runner-test-*.txt", "marker-123")
	if err != nil {
		t.Fatalf("MakeNote: %v", err)
	}
	defer os.Remove(p)
	got, err := os.ReadFile(p)
	if err != nil || string(got) != "marker-123" {
		t.Fatalf("note content = %q err=%v, want marker-123", got, err)
	}

	sse := strings.Join([]string{
		`data: {"type":"turn","turn":1}`,
		`data: {"type":"tool_call","name":"read","arguments":"{\"path\":\"/tmp/x\"}"}`,
		`data: {"type":"tool_result","output":"marker-123"}`,
		`data: {"type":"turn","turn":2}`,
		`data: {"type":"text","delta":"answer: "}`,
		`data: {"type":"text","delta":"marker-123"}`,
		`data: {"type":"done","output":"answer: marker-123"}`,
		"",
	}, "\n")
	var echo bytes.Buffer
	sum, err := ParseRunStream(strings.NewReader(sse), &echo)
	if err != nil {
		t.Fatalf("ParseRunStream: %v", err)
	}
	if sum.Turns != 2 || !sum.SawReadCall || sum.Results != "marker-123" || sum.Texts != "answer: marker-123" || sum.DoneOutput != "answer: marker-123" {
		t.Fatalf("unexpected summary: %+v", sum)
	}

	if _, err := ParseRunStream(strings.NewReader("data: {\"type\":\"error\",\"output\":\"boom\"}\n"), nil); err == nil {
		t.Fatal("expected error on stream error event")
	}
}

func TestCreateAndStreamRunHTTP(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/agents":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"ag_test"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/agents/ag_test/runs":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: {\"type\":\"turn\",\"turn\":1}\ndata: {\"type\":\"done\",\"output\":\"ok\"}\n"))
		case r.Method == http.MethodDelete && r.URL.Path == "/api/agents/ag_test":
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	id, err := CreateAgent(srv.Client(), srv.URL, webproto.SessionCreateRequest{Adapter: "openai", Model: "m"})
	if err != nil || id != "ag_test" {
		t.Fatalf("CreateAgent = %q, %v", id, err)
	}
	defer DeleteAgent(srv.Client(), srv.URL, id)

	sum, err := StreamRun(srv.Client(), srv.URL, id, "hi", nil)
	if err != nil || sum.Turns != 1 || sum.DoneOutput != "ok" {
		t.Fatalf("StreamRun = %+v, %v", sum, err)
	}
}
