package loop

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"anyagent/pkg/agent"
	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
	"anyagent/pkg/tools"
)

const testAdapterID ai.AdapterID = "loop-test-fake"

type streamHandler func(ctx context.Context, model string, opts ai.Options, inputs []ai.Input) (ai.Streamer, error)

type fakeAdapter struct {
	mu       sync.RWMutex
	handlers map[string]streamHandler
}

func (a *fakeAdapter) ID() ai.AdapterID              { return testAdapterID }
func (a *fakeAdapter) BaseURL() string               { return "http://fake.local" }
func (a *fakeAdapter) APIKey(explicit string) string { return explicit }
func (a *fakeAdapter) Models() []ai.Model            { return nil }
func (a *fakeAdapter) Generate(context.Context, string, ai.Options, []ai.Input) (ai.Result, error) {
	return ai.Result{}, errors.New("not implemented")
}

func (a *fakeAdapter) GenerateStream(ctx context.Context, model string, opts ai.Options, inputs []ai.Input) (ai.Streamer, error) {
	a.mu.RLock()
	h := a.handlers[model]
	a.mu.RUnlock()
	if h == nil {
		return nil, fmt.Errorf("fakeAdapter: no handler registered for model %q", model)
	}
	return h(ctx, model, opts, inputs)
}

var (
	registerFakeOnce sync.Once
	sharedFake       = &fakeAdapter{handlers: map[string]streamHandler{}}
	modelSeq         atomic.Uint64
)

func registerTestModel(t *testing.T, h streamHandler) string {
	t.Helper()
	registerFakeOnce.Do(func() {
		ai.Register(sharedFake)
	})
	model := fmt.Sprintf("%s-%d", t.Name(), modelSeq.Add(1))
	sharedFake.mu.Lock()
	sharedFake.handlers[model] = h
	sharedFake.mu.Unlock()
	t.Cleanup(func() {
		sharedFake.mu.Lock()
		delete(sharedFake.handlers, model)
		sharedFake.mu.Unlock()
	})
	return model
}

type sliceStreamer struct {
	events []ai.Event
	idx    int
	res    ai.Result
	err    error
	closed atomic.Bool
}

func (s *sliceStreamer) Next() bool {
	if s.closed.Load() || s.idx >= len(s.events) {
		return false
	}
	s.idx++
	return true
}

func (s *sliceStreamer) Event() ai.Event   { return s.events[s.idx-1] }
func (s *sliceStreamer) Result() ai.Result { return s.res }
func (s *sliceStreamer) Err() error        { return s.err }
func (s *sliceStreamer) Close() error {
	s.closed.Store(true)
	return nil
}

type funcTool struct {
	def  tools.Definition
	perm tools.Permission
	fn   func(ctx context.Context, args string) (string, error)
}

func (f funcTool) Definition() tools.Definition { return f.def }
func (f funcTool) Permission() tools.Permission { return f.perm }
func (f funcTool) Execute(ctx context.Context, args string) (string, error) {
	return f.fn(ctx, args)
}

func registerTenantTool(t *testing.T, tenantID, name string, perm tools.Permission, fn func(ctx context.Context, args string) (string, error)) {
	t.Helper()
	tools.Register(funcTool{
		def: tools.Definition{
			Tool: ai.Tool{
				Name:        name,
				Description: "test tool",
				Parameters: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"msg": map[string]any{"type": "string"},
					},
				},
			},
			Visibility: tools.VisibilityTenant,
			TenantID:   tenantID,
			Enabled:    true,
		},
		perm: perm,
		fn:   fn,
	})
}

func uniqueTenant(t *testing.T) string {
	return fmt.Sprintf("tenant-%s-%d", t.Name(), modelSeq.Add(1))
}

func TestLoopNewValidationAndEmptyInput(t *testing.T) {
	b := bus.New()
	defer b.Close()

	if _, err := New(nil, Options{Adapter: testAdapterID, Model: "m"}); err == nil {
		t.Fatal("expected error on nil bus")
	}
	if _, err := New(b, Options{Model: "m"}); err == nil {
		t.Fatal("expected error on empty adapter")
	}
	if _, err := New(b, Options{Adapter: testAdapterID}); err == nil {
		t.Fatal("expected error on empty model")
	}
	if _, err := New(b, Options{Adapter: testAdapterID, Model: "m", ApprovalMode: "bogus"}); err == nil {
		t.Fatal("expected error on invalid approval mode")
	}

	model := registerTestModel(t, func(context.Context, string, ai.Options, []ai.Input) (ai.Streamer, error) {
		return &sliceStreamer{res: ai.Result{Text: "ok"}}, nil
	})
	l, err := New(b, Options{TenantID: uniqueTenant(t), Adapter: testAdapterID, Model: model})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer l.Close()

	if err := l.Run(context.Background(), "", nil); err == nil {
		t.Fatal("expected error on empty input")
	}
}

func TestLoopSingleTurnStreamingAndDone(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tenant := uniqueTenant(t)
	var seenInputs []ai.Input
	var lastStream *sliceStreamer
	model := registerTestModel(t, func(_ context.Context, _ string, _ ai.Options, inputs []ai.Input) (ai.Streamer, error) {
		seenInputs = append([]ai.Input(nil), inputs...)
		lastStream = &sliceStreamer{
			events: []ai.Event{
				{Kind: ai.EventReasoning, Delta: "thinking..."},
				{Kind: ai.EventText, Delta: "hello "},
				{Kind: ai.EventText, Delta: "world"},
			},
			res: ai.Result{Text: "hello world"},
		}
		return lastStream, nil
	})

	ws := t.TempDir()
	agentsDir := filepath.Join(ws, ".agents")
	if err := os.MkdirAll(agentsDir, 0o755); err != nil {
		t.Fatalf("mkdir .agents: %v", err)
	}
	if err := os.WriteFile(filepath.Join(agentsDir, "AGENTS.md"), []byte("always be helpful"), 0o644); err != nil {
		t.Fatalf("write AGENTS.md: %v", err)
	}

	var deltaMu sync.Mutex
	var busDeltas []agent.ModelDelta
	unsubDelta, err := bus.Subscribe(context.Background(), b, string(agent.EventModelDelta), func(_ context.Context, e bus.Event[agent.ModelDelta]) error {
		deltaMu.Lock()
		busDeltas = append(busDeltas, e.Payload)
		deltaMu.Unlock()
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe delta: %v", err)
	}
	defer unsubDelta()

	l, err := New(b, Options{
		TenantID:  tenant,
		AgentID:   "ag-stream",
		Adapter:   testAdapterID,
		Model:     model,
		Workspace: ws,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer l.Close()

	if got := l.Context().Model(); got.Adapter != testAdapterID || got.Model != model || got.Instructions == "" {
		t.Fatalf("Model() = %+v", got)
	}

	var events []Event
	if err := l.Run(context.Background(), "say hi", func(ev Event) {
		events = append(events, ev)
	}); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if lastStream == nil || !lastStream.closed.Load() {
		t.Fatal("expected stream.Close() to be called on successful turn")
	}

	wantKinds := []Kind{KindTurn, KindReasoning, KindText, KindText, KindDone}
	if len(events) != len(wantKinds) {
		t.Fatalf("got %d events (%+v), want %d", len(events), events, len(wantKinds))
	}
	for i, wk := range wantKinds {
		if events[i].Type != wk {
			t.Errorf("events[%d].Type = %q, want %q", i, events[i].Type, wk)
		}
	}
	if last := events[len(events)-1]; last.Output != "hello world" || last.Turn != 1 {
		t.Errorf("done event = %+v, want Output=%q Turn=1", last, "hello world")
	}

	// Verify deterministic assembled context order: system, skills, user, status reminder.
	if len(seenInputs) < 4 {
		t.Fatalf("assembled inputs len = %d, want >= 4 (%#v)", len(seenInputs), seenInputs)
	}
	userMsg, ok := seenInputs[2].(ai.Message)
	if !ok || userMsg.Role != ai.RoleUser || userMsg.Content != "say hi" {
		t.Errorf("seenInputs[2] = %#v, want user message 'say hi'", seenInputs[2])
	}

	// Wait for bus deltas to flush.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		deltaMu.Lock()
		n := len(busDeltas)
		deltaMu.Unlock()
		if n == 3 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	deltaMu.Lock()
	defer deltaMu.Unlock()
	if len(busDeltas) != 3 || busDeltas[0].Kind != ai.EventReasoning || busDeltas[1].Kind != ai.EventText {
		t.Errorf("busDeltas = %+v", busDeltas)
	}
}

func TestLoopMaxTurnsExhausted(t *testing.T) {
	b := bus.New()
	defer b.Close()

	tenant := uniqueTenant(t)
	registerTenantTool(t, tenant, "noop_max", tools.PermRead, func(context.Context, string) (string, error) {
		return "ok", nil
	})

	calls := 0
	model := registerTestModel(t, func(context.Context, string, ai.Options, []ai.Input) (ai.Streamer, error) {
		calls++
		return &sliceStreamer{
			res: ai.Result{
				Outputs: []ai.Input{
					ai.ToolCall{CallID: fmt.Sprintf("c-%d", calls), Name: "noop_max", Arguments: `{}`},
				},
			},
		}, nil
	})

	l, err := New(b, Options{
		TenantID: tenant,
		Adapter:  testAdapterID,
		Model:    model,
		MaxTurns: 2,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer l.Close()

	err = l.Run(context.Background(), "loop forever", nil)
	if err == nil || !strings.Contains(err.Error(), "turn budget exhausted after 2 turns") {
		t.Fatalf("Run err = %v, want turn budget exhausted after 2 turns", err)
	}
	if calls != 2 {
		t.Errorf("model calls = %d, want 2", calls)
	}
}

func TestLoopModelStreamErrorPropagation(t *testing.T) {
	t.Run("request error", func(t *testing.T) {
		b := bus.New()
		defer b.Close()

		wantErr := errors.New("upstream 503")
		model := registerTestModel(t, func(context.Context, string, ai.Options, []ai.Input) (ai.Streamer, error) {
			return nil, wantErr
		})
		l, err := New(b, Options{TenantID: uniqueTenant(t), Adapter: testAdapterID, Model: model})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer l.Close()

		err = l.Run(context.Background(), "hi", nil)
		if !errors.Is(err, wantErr) {
			t.Fatalf("Run err = %v, want wrapping %v", err, wantErr)
		}
	})

	t.Run("mid-stream error", func(t *testing.T) {
		b := bus.New()
		defer b.Close()

		wantErr := errors.New("stream reset")
		model := registerTestModel(t, func(context.Context, string, ai.Options, []ai.Input) (ai.Streamer, error) {
			return &sliceStreamer{
				events: []ai.Event{{Kind: ai.EventText, Delta: "partial"}},
				err:    wantErr,
			}, nil
		})
		l, err := New(b, Options{TenantID: uniqueTenant(t), Adapter: testAdapterID, Model: model})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer l.Close()

		sawDone := false
		err = l.Run(context.Background(), "hi", func(ev Event) {
			if ev.Type == KindDone {
				sawDone = true
			}
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("Run err = %v, want wrapping %v", err, wantErr)
		}
		if sawDone {
			t.Error("unexpected KindDone event after stream error")
		}
	})
}

func TestLoopContextCancellationMidRun(t *testing.T) {
	b := bus.New()
	defer b.Close()

	started := make(chan struct{})
	model := registerTestModel(t, func(ctx context.Context, _ string, _ ai.Options, _ []ai.Input) (ai.Streamer, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	l, err := New(b, Options{TenantID: uniqueTenant(t), Adapter: testAdapterID, Model: model})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer l.Close()

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- l.Run(ctx, "cancel me", nil)
	}()

	<-started
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run err = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
}

func TestLoopCloseCleanup(t *testing.T) {
	b := bus.New()
	defer b.Close()

	model := registerTestModel(t, func(context.Context, string, ai.Options, []ai.Input) (ai.Streamer, error) {
		return &sliceStreamer{res: ai.Result{Text: "ok"}}, nil
	})
	l, err := New(b, Options{
		TenantID: uniqueTenant(t),
		AgentID:  "ag-close",
		Adapter:  testAdapterID,
		Model:    model,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Store a session manifest to verify Close() drops it via Executor.Close().
	manifestCtx := resource.WithScope(context.Background(), resource.Scope{
		AgentID: l.ID(),
		Bus:     b,
	})
	tools.StoreManifestContext(manifestCtx, tools.Manifest{
		ID:     "m-close",
		Status: tools.ManifestCompleted,
		Output: "persisted",
	})
	if _, ok := tools.LoadManifestContext(manifestCtx, "m-close"); !ok {
		t.Fatal("expected manifest to be stored before Close")
	}

	before := len(l.History())
	l.Close()
	l.Close() // idempotent

	if _, ok := tools.LoadManifestContext(manifestCtx, "m-close"); ok {
		t.Error("expected session manifest to be cleared after Loop.Close")
	}

	done := make(chan struct{}, 1)
	unsub, err := bus.Subscribe(context.Background(), b, "test.close_sentinel", func(_ context.Context, _ bus.Event[struct{}]) error {
		done <- struct{}{}
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe sentinel: %v", err)
	}
	defer unsub()

	ctx := context.Background()
	if _, err := bus.Publish(ctx, b, tools.EventCompleted, l.ID(), tools.Completed{InvocationID: "inv_late", Output: "late"}); err != nil {
		t.Fatalf("Publish tools.completed: %v", err)
	}
	if _, err := bus.Publish(ctx, b, resource.EventAgentMessage, l.ID(), resource.AgentMessage{To: l.ID(), Content: "late"}); err != nil {
		t.Fatalf("Publish agent.message: %v", err)
	}
	if _, err := bus.Publish(ctx, b, resource.EventTimeDelivered, l.ID(), resource.TimeDelivered{ID: "t1", Content: "late"}); err != nil {
		t.Fatalf("Publish time.delivered: %v", err)
	}
	if _, err := bus.Publish(ctx, b, "test.close_sentinel", l.ID(), struct{}{}); err != nil {
		t.Fatalf("Publish sentinel: %v", err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("sentinel not processed within 2s")
	}

	if after := len(l.History()); after != before {
		t.Errorf("History length mutated after Close: before=%d after=%d", before, after)
	}
}

func TestLoopBindsPerInstanceOTelMeterProvider(t *testing.T) {
	prev := otel.GetMeterProvider()
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prev)
		_ = mp.Shutdown(context.Background())
	})

	b := bus.New()
	defer b.Close()

	model := registerTestModel(t, func(context.Context, string, ai.Options, []ai.Input) (ai.Streamer, error) {
		return &sliceStreamer{res: ai.Result{Text: "metered"}}, nil
	})
	l, err := New(b, Options{TenantID: uniqueTenant(t), Adapter: testAdapterID, Model: model})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer l.Close()

	if err := l.Run(context.Background(), "measure", nil); err != nil {
		t.Fatalf("Run: %v", err)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("Collect: %v", err)
	}
	got := map[string]bool{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			got[m.Name] = true
		}
	}
	for _, want := range []string{"anyagent.runs", "anyagent.run.duration", "gen_ai.client.operation.duration"} {
		if !got[want] {
			t.Errorf("missing OTel metric %q in %v", want, got)
		}
	}
}
