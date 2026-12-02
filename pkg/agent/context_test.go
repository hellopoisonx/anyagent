package agent

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
)

type quotaPayload struct {
	Max int `json:"max"`
}

func recvEvent[T any](t *testing.T, ch <-chan T, within time.Duration) T {
	t.Helper()
	select {
	case e := <-ch:
		return e
	case <-time.After(within):
		t.Fatalf("timed out waiting for event after %s", within)
		var zero T
		return zero
	}
}

func TestNewPanicsOnInvalidArgs(t *testing.T) {
	b := bus.New()
	defer b.Close()

	cases := []struct {
		name     string
		tenantID string
		id       string
		bus      *bus.Bus
	}{
		{name: "empty tenant", tenantID: "", id: "ag1", bus: b},
		{name: "empty id", tenantID: "t1", id: "", bus: b},
		{name: "nil bus", tenantID: "t1", id: "ag1", bus: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Fatalf("New(%v, %q, %q): expected panic", tc.bus, tc.tenantID, tc.id)
				}
			}()
			New(tc.bus, tc.tenantID, tc.id)
		})
	}
}

func TestTokenBudgetBoundary(t *testing.T) {
	b := bus.New()
	defer b.Close()
	c := New(b, "t1", "ag1")

	if got := c.Budget(); got.Remaining() != -1 || got.Exceeded() {
		t.Fatalf("unlimited budget = %+v, want Remaining=-1 Exceeded=false", got)
	}

	c.SetBudgetLimit(100)
	if c.RecordUsage(60, 0) {
		t.Fatal("exceeded reported before reaching limit")
	}
	if !c.RecordUsage(0, 40) {
		t.Fatal("exceeded not reported at exact limit")
	}

	got := c.Budget()
	if got.Used() != 100 {
		t.Errorf("Used = %d, want 100", got.Used())
	}
	if got.Remaining() != 0 {
		t.Errorf("Remaining = %d, want 0", got.Remaining())
	}
	if !got.Exceeded() {
		t.Error("Exceeded = false, want true")
	}

	createdAt, updatedAt, statBudget, events := c.Stat()
	if createdAt.IsZero() || updatedAt.Before(createdAt) {
		t.Errorf("unexpected timestamps created=%v updated=%v", createdAt, updatedAt)
	}
	if statBudget != got {
		t.Errorf("Stat budget = %+v, want %+v", statBudget, got)
	}
	if events != 0 {
		t.Errorf("Stat eventCount = %d, want 0", events)
	}
}

func TestWireTypesJSONTags(t *testing.T) {
	cases := []struct {
		name     string
		val      any
		wantKeys []string
	}{
		{
			name:     "TokenBudget",
			val:      TokenBudget{Limit: 100, UsedPrompt: 30, UsedCompletion: 40},
			wantKeys: []string{"limit", "usedPrompt", "usedCompletion"},
		},
		{
			name:     "OutOfBudget",
			val:      OutOfBudget{Limit: 100, UsedPrompt: 30, UsedCompletion: 40},
			wantKeys: []string{"limit", "usedPrompt", "usedCompletion"},
		},
		{
			name:     "ModelState",
			val:      ModelState{Adapter: "openai", Model: "gpt-5", Instructions: "hi"},
			wantKeys: []string{"adapter", "model", "instructions"},
		},
		{
			name:     "ModelDelta",
			val:      ModelDelta{Kind: ai.EventText, Delta: "hi"},
			wantKeys: []string{"kind", "delta"},
		},
		{
			name:     "ToolCall",
			val:      ToolCall{CallID: "c1", Name: "read", Arguments: "{}"},
			wantKeys: []string{"callID", "name", "arguments"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(tc.val)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			var m map[string]any
			if err := json.Unmarshal(raw, &m); err != nil {
				t.Fatalf("unmarshal: %v", err)
			}
			if len(m) != len(tc.wantKeys) {
				t.Fatalf("keys = %v, want %v (raw=%s)", m, tc.wantKeys, raw)
			}
			for _, k := range tc.wantKeys {
				if _, ok := m[k]; !ok {
					t.Errorf("missing key %q in %s", k, raw)
				}
			}
		})
	}
}

func TestEmitEndToEnd(t *testing.T) {
	b := bus.New()
	defer b.Close()
	c := New(b, "t1", "ag1")
	c.SetBudgetLimit(100)
	c.RecordUsage(60, 50)

	chQuota := make(chan bus.Event[quotaPayload], 2)
	chUser := make(chan bus.Event[UserInput], 1)
	chInst := make(chan bus.Event[Instructions], 1)
	chSkills := make(chan bus.Event[Skills], 1)
	chOOB := make(chan bus.Event[OutOfBudget], 1)
	chDelta := make(chan bus.Event[ModelDelta], 1)
	chTool := make(chan bus.Event[ToolCall], 1)

	mustSub := func(unsub func(), err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("bus.Subscribe: %v", err)
		}
		t.Cleanup(unsub)
	}
	mustSub(bus.Subscribe[quotaPayload](context.Background(), b, "agent.quota", func(_ context.Context, e bus.Event[quotaPayload]) error {
		chQuota <- e
		return nil
	}))
	mustSub(bus.Subscribe[UserInput](context.Background(), b, string(EventUserInput), func(_ context.Context, e bus.Event[UserInput]) error {
		chUser <- e
		return nil
	}))
	mustSub(bus.Subscribe[Instructions](context.Background(), b, string(EventInstructions), func(_ context.Context, e bus.Event[Instructions]) error {
		chInst <- e
		return nil
	}))
	mustSub(bus.Subscribe[Skills](context.Background(), b, string(EventSkills), func(_ context.Context, e bus.Event[Skills]) error {
		chSkills <- e
		return nil
	}))
	mustSub(bus.Subscribe[OutOfBudget](context.Background(), b, string(EventOutOfBudget), func(_ context.Context, e bus.Event[OutOfBudget]) error {
		chOOB <- e
		return nil
	}))
	mustSub(bus.Subscribe[ModelDelta](context.Background(), b, string(EventModelDelta), func(_ context.Context, e bus.Event[ModelDelta]) error {
		chDelta <- e
		return nil
	}))
	mustSub(bus.Subscribe[ToolCall](context.Background(), b, string(EventToolCall), func(_ context.Context, e bus.Event[ToolCall]) error {
		chTool <- e
		return nil
	}))

	// Default startup CorrelationID.
	wantQuota := quotaPayload{Max: 7}
	if err := Emit(context.Background(), c, "agent.quota", wantQuota); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	e := recvEvent(t, chQuota, time.Second)
	if e.AgentID != c.ID || e.CorrelationID != c.CorrelationID || e.Payload != wantQuota {
		t.Errorf("default correlation event = %+v, want agent=%q correlation=%q payload=%+v", e, c.ID, c.CorrelationID, wantQuota)
	}

	// Explicit CorrelationID on ctx is preserved.
	tracedCtx := bus.WithCorrelationID(context.Background(), "tr-custom")
	if err := Emit(tracedCtx, c, "agent.quota", quotaPayload{Max: 9}); err != nil {
		t.Fatalf("Emit(correlated): %v", err)
	}
	eTraced := recvEvent(t, chQuota, time.Second)
	if eTraced.CorrelationID != "tr-custom" {
		t.Errorf("CorrelationID = %q, want %q", eTraced.CorrelationID, "tr-custom")
	}

	if err := c.EmitUserInput(context.Background(), "hello"); err != nil {
		t.Fatalf("EmitUserInput: %v", err)
	}
	if got := recvEvent(t, chUser, time.Second).Payload.Content; got != "hello" {
		t.Errorf("UserInput.Content = %q, want %q", got, "hello")
	}

	if err := c.EmitInstructions(context.Background(), "rules"); err != nil {
		t.Fatalf("EmitInstructions: %v", err)
	}
	if got := recvEvent(t, chInst, time.Second).Payload.Content; got != "rules" {
		t.Errorf("Instructions.Content = %q, want %q", got, "rules")
	}

	if err := c.EmitSkills(context.Background(), "skills"); err != nil {
		t.Fatalf("EmitSkills: %v", err)
	}
	if got := recvEvent(t, chSkills, time.Second).Payload.Content; got != "skills" {
		t.Errorf("Skills.Content = %q, want %q", got, "skills")
	}

	if err := c.EmitOutOfBudget(context.Background()); err != nil {
		t.Fatalf("EmitOutOfBudget: %v", err)
	}
	wantOOB := OutOfBudget{Limit: 100, UsedPrompt: 60, UsedCompletion: 50}
	if got := recvEvent(t, chOOB, time.Second).Payload; got != wantOOB {
		t.Errorf("OutOfBudget = %+v, want %+v", got, wantOOB)
	}

	if err := c.EmitModelDelta(context.Background(), ai.EventText, "tok"); err != nil {
		t.Fatalf("EmitModelDelta: %v", err)
	}
	wantDelta := ModelDelta{Kind: ai.EventText, Delta: "tok"}
	if got := recvEvent(t, chDelta, time.Second).Payload; got != wantDelta {
		t.Errorf("ModelDelta = %+v, want %+v", got, wantDelta)
	}

	if err := c.EmitToolCall(context.Background(), "c1", "read", `{"p":"x"}`); err != nil {
		t.Fatalf("EmitToolCall: %v", err)
	}
	wantTool := ToolCall{CallID: "c1", Name: "read", Arguments: `{"p":"x"}`}
	if got := recvEvent(t, chTool, time.Second).Payload; got != wantTool {
		t.Errorf("ToolCall = %+v, want %+v", got, wantTool)
	}

	// Marshal error must not increment eventCount.
	if err := Emit(context.Background(), c, "agent.bad", func() {}); err == nil {
		t.Fatal("Emit(unmarshalable): expected error")
	}

	_, _, _, count := c.Stat()
	if count != 8 {
		t.Errorf("Stat eventCount = %d, want 8", count)
	}
}

func TestContextConcurrentAccess(t *testing.T) {
	b := bus.New()
	defer b.Close()
	c := New(b, "t1", "ag1")
	c.SetBudgetLimit(10000)

	const workers = 8
	const iters = 25
	var wg sync.WaitGroup
	wg.Add(workers)
	for g := range workers {
		go func(id int) {
			defer wg.Done()
			for range iters {
				c.SetModel(ModelState{Adapter: "openai", Model: "gpt-5", Instructions: "be concise"})
				_ = c.Model()
				c.SetBudgetLimit(10000)
				c.RecordUsage(2, 3)
				_ = c.Budget()
				_, _, _, _ = c.Stat()
				if err := c.EmitModelDelta(context.Background(), ai.EventText, "x"); err != nil {
					t.Errorf("worker %d EmitModelDelta: %v", id, err)
				}
			}
		}(g)
	}
	wg.Wait()

	_, _, budget, events := c.Stat()
	if wantPrompt := workers * iters * 2; budget.UsedPrompt != wantPrompt {
		t.Errorf("UsedPrompt = %d, want %d", budget.UsedPrompt, wantPrompt)
	}
	if wantComp := workers * iters * 3; budget.UsedCompletion != wantComp {
		t.Errorf("UsedCompletion = %d, want %d", budget.UsedCompletion, wantComp)
	}
	if wantEvents := workers * iters; events != wantEvents {
		t.Errorf("eventCount = %d, want %d", events, wantEvents)
	}
}
