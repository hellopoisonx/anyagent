package ai

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
)

type stubStreamer struct {
	events []Event
	idx    int
	result Result
	err    error
	closed bool
}

func (s *stubStreamer) Next() bool {
	if s.idx < len(s.events) {
		s.idx++
		return true
	}
	return false
}

func (s *stubStreamer) Event() Event { return s.events[s.idx-1] }
func (s *stubStreamer) Result() Result {
	return s.result
}
func (s *stubStreamer) Err() error   { return s.err }
func (s *stubStreamer) Close() error { s.closed = true; return nil }

type stubAdapter struct {
	id         AdapterID
	baseURL    string
	models     []Model
	lastModel  string
	lastOpts   Options
	lastInputs []Input
	genResult  Result
	genErr     error
	streamer   Streamer
	streamErr  error
}

func (a *stubAdapter) ID() AdapterID          { return a.id }
func (a *stubAdapter) BaseURL() string        { return a.baseURL }
func (a *stubAdapter) APIKey(s string) string { return s }
func (a *stubAdapter) Models() []Model        { return a.models }
func (a *stubAdapter) Generate(_ context.Context, model string, opts Options, inputs []Input) (Result, error) {
	a.lastModel = model
	a.lastOpts = opts
	a.lastInputs = inputs
	return a.genResult, a.genErr
}
func (a *stubAdapter) GenerateStream(_ context.Context, model string, opts Options, inputs []Input) (Streamer, error) {
	a.lastModel = model
	a.lastOpts = opts
	a.lastInputs = inputs
	return a.streamer, a.streamErr
}

func registerTestAdapter(t *testing.T, a Adapter) {
	t.Helper()
	Register(a)
	t.Cleanup(func() {
		registryMu.Lock()
		delete(registry, a.ID())
		registryMu.Unlock()
	})
}

func mustPanic(t *testing.T, what string, fn func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("expected panic: %s", what)
		}
	}()
	fn()
}

func TestRegistryValidationDuplicateAndConcurrency(t *testing.T) {
	mustPanic(t, "nil adapter", func() { Register(nil) })
	mustPanic(t, "empty adapter ID", func() { Register(&stubAdapter{id: ""}) })

	a1 := &stubAdapter{id: "test-z-adapter"}
	a2 := &stubAdapter{id: "test-a-adapter"}
	registerTestAdapter(t, a1)
	registerTestAdapter(t, a2)

	mustPanic(t, "duplicate adapter ID", func() { Register(&stubAdapter{id: "test-a-adapter"}) })

	got, ok := Lookup("test-a-adapter")
	if !ok || got.ID() != "test-a-adapter" {
		t.Fatalf("Lookup(test-a-adapter) = %v, %v", got, ok)
	}
	if _, ok := Lookup("does-not-exist"); ok {
		t.Fatal("Lookup(does-not-exist) = true, want false")
	}

	all := Adapters()
	for i := 1; i < len(all); i++ {
		if all[i-1].ID() >= all[i].ID() {
			t.Fatalf("Adapters() not strictly sorted: %v", all)
		}
	}

	// Concurrent reads and registration of distinct IDs must be race-free.
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := AdapterID("test-concurrent-" + string(rune('a'+i)))
			registerTestAdapter(t, &stubAdapter{id: id})
			_, _ = Lookup(id)
			_ = Adapters()
		}(i)
	}
	wg.Wait()
}

func TestModelsAndResolveErrors(t *testing.T) {
	a := &stubAdapter{
		id:     "test-models",
		models: []Model{{ID: "m1", ContextTokens: 1000, Vision: true, Efforts: []Effort{EffortLow, EffortHigh}, DefaultEffort: EffortLow}},
	}
	registerTestAdapter(t, a)

	ms, err := Models("test-models")
	if err != nil || len(ms) != 1 || ms[0].ID != "m1" {
		t.Fatalf("Models(test-models) = %+v, %v", ms, err)
	}

	_, err = Models("no-such-provider")
	if err == nil || !strings.Contains(err.Error(), "anyagent/pkg/ai/adapter/<name>") {
		t.Fatalf("Models(unknown) = %v, want public adapter import hint", err)
	}

	if _, err := Generate(context.Background(), Request{Model: "m1"}); err == nil || !strings.Contains(err.Error(), "adapter required") {
		t.Errorf("empty adapter err = %v", err)
	}
	if _, err := Generate(context.Background(), Request{Adapter: "test-models"}); err == nil || !strings.Contains(err.Error(), "model required") {
		t.Errorf("empty model err = %v", err)
	}
	if _, err := Generate(context.Background(), Request{Adapter: "missing", Model: "m1"}); err == nil || !strings.Contains(err.Error(), "anyagent/pkg/ai/adapter/<name>") {
		t.Errorf("unknown adapter err = %v, want public adapter import hint", err)
	}
}

func TestGenerateAndGenerateStreamRouting(t *testing.T) {
	sys := []Input{Message{Role: RoleSystem, Content: "skill"}}
	dyn := []Input{
		Message{Role: RoleUser, Content: "hi"},
		Message{Role: RoleNotification, Content: "async done"},
	}
	outs := []Input{
		Reasoning{ID: "r1", Content: "cot"},
		ToolCall{CallID: "c1", Name: "f", Arguments: "{}"},
	}
	a := &stubAdapter{
		id:        "test-route",
		genResult: Result{Text: "answer", Outputs: outs},
	}
	registerTestAdapter(t, a)

	req := Request{
		Adapter:      "test-route",
		Model:        "m1",
		Instructions: "sys prompt",
		System:       sys,
		Tools:        []Tool{{Name: "f"}},
		APIKey:       "k1",
		BaseURL:      "https://example.test",
		Effort:       EffortMedium,
		Inputs:       dyn,
	}
	res, err := Generate(context.Background(), req)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if res.Text != "answer" {
		t.Errorf("Text = %q, want answer", res.Text)
	}
	if !reflect.DeepEqual(res.Outputs, outs) {
		t.Errorf("Result.Outputs = %#v, want %#v", res.Outputs, outs)
	}
	// Adapter received System ahead of Inputs and all mapped Options.
	wantCombined := append(append([]Input(nil), sys...), dyn...)
	if !reflect.DeepEqual(a.lastInputs, wantCombined) {
		t.Errorf("adapter inputs = %#v, want %#v", a.lastInputs, wantCombined)
	}
	if a.lastModel != "m1" || a.lastOpts.APIKey != "k1" || a.lastOpts.BaseURL != "https://example.test" ||
		a.lastOpts.Effort != EffortMedium || a.lastOpts.Instructions != "sys prompt" || len(a.lastOpts.Tools) != 1 {
		t.Errorf("forwarded options mismatch: model=%q opts=%+v", a.lastModel, a.lastOpts)
	}

	// Error propagation from Generate.
	a.genErr = errors.New("boom")
	if _, err := Generate(context.Background(), req); !errors.Is(err, a.genErr) {
		t.Errorf("Generate err = %v, want %v", err, a.genErr)
	}

	// GenerateStream returns the adapter's Streamer directly.
	stStub := &stubStreamer{
		events: []Event{{Kind: EventReasoning, Delta: "r"}, {Kind: EventText, Delta: "t"}},
		result: Result{Text: "t", Outputs: outs},
	}
	a.streamer = stStub
	st, err := GenerateStream(context.Background(), req)
	if err != nil {
		t.Fatalf("GenerateStream: %v", err)
	}
	var gotEvents []Event
	for st.Next() {
		gotEvents = append(gotEvents, st.Event())
	}
	if st.Err() != nil {
		t.Fatalf("Streamer.Err = %v", st.Err())
	}
	if !reflect.DeepEqual(gotEvents, stStub.events) {
		t.Errorf("events = %+v, want %+v", gotEvents, stStub.events)
	}
	sRes := st.Result()
	if sRes.Text != "t" || !reflect.DeepEqual(sRes.Outputs, outs) {
		t.Errorf("Streamer.Result = %#v", sRes)
	}
	if err := st.Close(); err != nil || !stStub.closed {
		t.Errorf("Stream.Close err=%v closed=%v", err, stStub.closed)
	}

	// Error propagation from GenerateStream.
	a.streamErr = errors.New("stream fail")
	if _, err := GenerateStream(context.Background(), req); !errors.Is(err, a.streamErr) {
		t.Errorf("GenerateStream err = %v, want %v", err, a.streamErr)
	}
}
