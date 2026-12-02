package tools

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
)

// permTool is a stubTool that declares a Permission tier the way built-in
// tools do, through Permissioner.
type permTool struct {
	stubTool
	perm Permission
}

func (p permTool) Permission() Permission { return p.perm }

func registerPermStub(t *testing.T, name string, perm Permission, out string) permTool {
	t.Helper()
	stub := permTool{
		stubTool: stubTool{def: stubDef(name), out: out, args: make(chan string, 8)},
		perm:     perm,
	}
	Register(stub)
	return stub
}

func stubCall(stub permTool, callID string) ai.ToolCall {
	return ai.ToolCall{CallID: callID, Name: stub.def.Name, Arguments: `{"command": "go"}`}
}

func newApprovalExecutor(t *testing.T, mode ApprovalMode) *Executor {
	t.Helper()
	b := bus.New()
	t.Cleanup(func() { _ = b.Close() })
	ex := NewExecutor(b, "", "ag-approval")
	if err := ex.SetApprovalMode(mode); err != nil {
		t.Fatalf("SetApprovalMode(%q): %v", mode, err)
	}
	return ex
}

func hasPending(ex *Executor, callID string) bool {
	for _, p := range ex.PendingApprovals() {
		if p.CallID == callID {
			return true
		}
	}
	return false
}

// runPending starts ex.Run(call) in the background and returns once callID
// is parked as a pending approval; the ToolResult arrives on the channel.
func runPending(t *testing.T, ex *Executor, call ai.ToolCall) <-chan RunResult {
	t.Helper()
	done := make(chan RunResult, 1)
	go func() { done <- ex.Run(context.Background(), call) }()
	deadline := time.Now().Add(2 * time.Second)
	for !hasPending(ex, call.CallID) {
		if time.Now().After(deadline) {
			t.Fatalf("call %q never parked as a pending approval", call.CallID)
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case res := <-done:
		t.Fatalf("Run returned %q before the approval was resolved", res.Result.Output)
	default:
	}
	return done
}

func awaitResult(t *testing.T, done <-chan RunResult) RunResult {
	t.Helper()
	select {
	case res := <-done:
		return res
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return within 2s")
		return RunResult{}
	}
}

func TestParseApprovalMode(t *testing.T) {
	valid := map[string]ApprovalMode{
		"": ApprovalYolo, "yolo": ApprovalYolo, " write ": ApprovalWrite,
		"read_only": ApprovalReadOnly, "read only": ApprovalReadOnly,
		"read-only": ApprovalReadOnly, "readonly": ApprovalReadOnly,
		"ask": ApprovalAsk,
	}
	for raw, want := range valid {
		if got, err := ParseApprovalMode(raw); err != nil || got != want {
			t.Errorf("ParseApprovalMode(%q) = %q, %v; want %q", raw, got, err, want)
		}
	}
	for _, raw := range []string{"auto", "READ_ONLY", "full", "asks"} {
		if _, err := ParseApprovalMode(raw); !errors.Is(err, ErrInvalidApprovalMode) {
			t.Errorf("ParseApprovalMode(%q) error = %v, want ErrInvalidApprovalMode", raw, err)
		}
	}
}

func TestRegisterPermission(t *testing.T) {
	plain := registerStub(t, "perm_unclassified", "", nil)
	if got, ok := PermissionForTenant("", plain.def.Name); !ok || got != PermExec {
		t.Errorf("unclassified tool permission = %q, %v; want %q", got, ok, PermExec)
	}
	read := registerPermStub(t, "perm_read_tier", PermRead, "r")
	if got, _ := PermissionForTenant("", read.def.Name); got != PermRead {
		t.Errorf("declared permission = %q, want %q", got, PermRead)
	}
	if _, ok := PermissionForTenant("", "perm_missing_tool"); ok {
		t.Error("PermissionForTenant reported an unregistered tool")
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("Register accepted an invalid permission tier")
			}
		}()
		Register(permTool{stubTool: stubTool{def: stubDef("perm_bogus")}, perm: "bogus"})
	}()
}

// TestApprovalModeMatrix pins which mode prompts for which tier: every
// gated combination parks as a pending request carrying its tier, and
// releasing it runs the tool.
func TestApprovalModeMatrix(t *testing.T) {
	stubs := map[Permission]permTool{
		PermRead:  registerPermStub(t, "matrix_read", PermRead, "read ok"),
		PermWrite: registerPermStub(t, "matrix_write", PermWrite, "write ok"),
		PermExec:  registerPermStub(t, "matrix_exec", PermExec, "exec ok"),
	}
	gated := map[ApprovalMode]map[Permission]bool{
		ApprovalYolo:     {},
		ApprovalWrite:    {PermExec: true},
		ApprovalReadOnly: {PermWrite: true, PermExec: true},
		ApprovalAsk:      {PermRead: true, PermWrite: true, PermExec: true},
	}
	for mode, prompts := range gated {
		ex := newApprovalExecutor(t, mode)
		for perm, stub := range stubs {
			call := stubCall(stub, "c-"+string(perm))
			if !prompts[perm] {
				if res := ex.Run(context.Background(), call); res.Result.Output != stub.out {
					t.Errorf("%s: %s tool output = %q, want %q", mode, perm, res.Result.Output, stub.out)
				}
				continue
			}
			done := runPending(t, ex, call)
			pending := ex.PendingApprovals()
			if len(pending) != 1 || pending[0].CallID != call.CallID || pending[0].Permission != perm || pending[0].Name != call.Name {
				t.Errorf("%s: pending = %+v, want one %s request for %s", mode, pending, perm, call.CallID)
			}
			if _, err := ex.ResolveApproval(call.CallID, ApprovalDecision{Approved: true}); err != nil {
				t.Fatalf("%s: resolve %s: %v", mode, perm, err)
			}
			if res := awaitResult(t, done); res.Result.Output != stub.out {
				t.Errorf("%s: approved %s tool output = %q, want %q", mode, perm, res.Result.Output, stub.out)
			}
			if left := ex.PendingApprovals(); len(left) != 0 {
				t.Errorf("%s: approvals left pending after resolve: %+v", mode, left)
			}
		}
	}
}

func TestApprovalDenyReturnsToolError(t *testing.T) {
	stub := registerPermStub(t, "deny_exec", PermExec, "ran")
	ex := newApprovalExecutor(t, ApprovalReadOnly)
	call := stubCall(stub, "c-deny")

	done := runPending(t, ex, call)
	res, err := ex.ResolveApproval(call.CallID, ApprovalDecision{Approved: false, Reason: "destructive"})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if res.Approved || res.CallID != call.CallID || res.Name != call.Name || res.Reason != "destructive" {
		t.Errorf("resolution = %+v, want a denial of %s citing the reason", res, call.CallID)
	}
	got := awaitResult(t, done)
	if got.Result.CallID != call.CallID || !strings.HasPrefix(got.Result.Output, "error:") || !strings.Contains(got.Result.Output, "destructive") {
		t.Errorf("ToolResult = %+v, want an error result carrying the denial reason", got)
	}
	select {
	case args := <-stub.args:
		t.Errorf("denied call executed the tool: %s", args)
	default:
	}

	// A denial is only remembered when asked for: the next call prompts again.
	done = runPending(t, ex, call)
	if _, err := ex.ResolveApproval(call.CallID, ApprovalDecision{Approved: true}); err != nil {
		t.Fatalf("second resolve: %v", err)
	}
	if res := awaitResult(t, done); res.Result.Output != "ran" {
		t.Errorf("second call output = %q, want the tool to run once approved", res.Result.Output)
	}
}

func TestApprovalRemember(t *testing.T) {
	ex := newApprovalExecutor(t, ApprovalAsk)

	// remember=true: the verdict sticks to the tool for the session.
	sticky := registerPermStub(t, "remember_sticky", PermWrite, "wrote")
	done := runPending(t, ex, stubCall(sticky, "c-sticky-1"))
	if _, err := ex.ResolveApproval("c-sticky-1", ApprovalDecision{Approved: true, Remember: true}); err != nil {
		t.Fatalf("resolve: %v", err)
	}
	awaitResult(t, done)
	if res := ex.Run(context.Background(), stubCall(sticky, "c-sticky-2")); res.Result.Output != "wrote" {
		t.Errorf("remembered approval: output = %q, want the tool to run without a prompt", res.Result.Output)
	}
	if got := ex.RememberedTools(); !got[sticky.def.Name] {
		t.Errorf("remembered tools = %v, want %q approved", got, sticky.def.Name)
	}

	denied := registerPermStub(t, "remember_denied", PermExec, "ran")
	done = runPending(t, ex, stubCall(denied, "c-denied-1"))
	if _, err := ex.ResolveApproval("c-denied-1", ApprovalDecision{Approved: false, Remember: true}); err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if got := awaitResult(t, done); !strings.Contains(got.Result.Output, "denied") {
		t.Errorf("denied output = %q, want the denial", got.Result.Output)
	}
	if res := ex.Run(context.Background(), stubCall(denied, "c-denied-2")); !strings.Contains(res.Result.Output, "denied") {
		t.Errorf("remembered denial: output = %q, want the tool blocked without a prompt", res.Result.Output)
	}
	select {
	case args := <-denied.args:
		t.Errorf("remembered denial executed the tool: %s", args)
	default:
	}
	if got := ex.RememberedTools(); got[denied.def.Name] {
		t.Errorf("remembered denial recorded as approved: %v", got)
	}

	// remember=false (the default) decides that one call only.
	once := registerPermStub(t, "remember_once", PermRead, "read")
	for _, callID := range []string{"c-once-1", "c-once-2"} {
		done = runPending(t, ex, stubCall(once, callID))
		if _, err := ex.ResolveApproval(callID, ApprovalDecision{Approved: true}); err != nil {
			t.Fatalf("resolve %s: %v", callID, err)
		}
		awaitResult(t, done)
	}
}

// TestApprovalEvents: the request reaches the bus and the observer before
// Run can continue, and the resolution reaches both once settled.
func TestApprovalEvents(t *testing.T) {
	b := bus.New()
	defer b.Close()
	ex := NewExecutor(b, "", "ag-events")
	if err := ex.SetApprovalMode(ApprovalAsk); err != nil {
		t.Fatalf("SetApprovalMode: %v", err)
	}
	stub := registerPermStub(t, "events_exec", PermExec, "ok")

	requested := make(chan bus.Event[ApprovalRequest], 1)
	resolved := make(chan bus.Event[ApprovalResolution], 1)
	if _, err := bus.Subscribe(context.Background(), b, string(EventApprovalRequested), func(_ context.Context, e bus.Event[ApprovalRequest]) error {
		requested <- e
		return nil
	}); err != nil {
		t.Fatalf("Subscribe approval_requested: %v", err)
	}
	if _, err := bus.Subscribe(context.Background(), b, string(EventApprovalResolved), func(_ context.Context, e bus.Event[ApprovalResolution]) error {
		resolved <- e
		return nil
	}); err != nil {
		t.Fatalf("Subscribe approval_resolved: %v", err)
	}
	onRequested := make(chan ApprovalRequest, 1)
	onResolved := make(chan ApprovalResolution, 1)
	ctx := WithApprovalObserver(context.Background(), ApprovalObserver{
		OnRequested: func(r ApprovalRequest) { onRequested <- r },
		OnResolved:  func(r ApprovalResolution) { onResolved <- r },
	})
	call := ai.ToolCall{CallID: "c-events", Name: stub.def.Name, Arguments: `{"command": "ls"}`}
	done := make(chan RunResult, 1)
	go func() { done <- ex.Run(ctx, call) }()

	var req ApprovalRequest
	select {
	case req = <-onRequested:
	case <-time.After(2 * time.Second):
		t.Fatal("observer was not notified of the request")
	}
	if req.CallID != call.CallID || req.Name != call.Name || req.Arguments != call.Arguments || req.Permission != PermExec || req.CreatedAt.IsZero() {
		t.Errorf("request = %+v, want %s call %s with its arguments", req, PermExec, call.CallID)
	}
	select {
	case e := <-requested:
		if e.AgentID != "ag-events" || e.Payload.CallID != call.CallID || e.Payload.Permission != PermExec {
			t.Errorf("approval_requested event = %+v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no tools.approval_requested event")
	}

	if _, err := ex.ResolveApproval(call.CallID, ApprovalDecision{Approved: false, Remember: true, Reason: "nope"}); err != nil {
		t.Fatalf("resolve: %v", err)
	}
	select {
	case e := <-resolved:
		if e.Payload.CallID != call.CallID || e.Payload.Approved || !e.Payload.Remember || e.Payload.Reason != "nope" {
			t.Errorf("approval_resolved event = %+v", e.Payload)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no tools.approval_resolved event")
	}
	awaitResult(t, done)
	select {
	case r := <-onResolved:
		if r.CallID != call.CallID || r.Approved || !r.Remember {
			t.Errorf("observer resolution = %+v, want the remembered denial", r)
		}
	default:
		t.Fatal("Run returned before the observer saw the resolution")
	}
}

// TestApprovalGatesAsyncBeforeSpawn: the async knob cannot skip the gate —
// a denied call yields neither a placeholder nor a background run.
func TestApprovalGatesAsyncBeforeSpawn(t *testing.T) {
	b := bus.New()
	defer b.Close()
	ex := NewExecutor(b, "", "ag-async")
	if err := ex.SetApprovalMode(ApprovalWrite); err != nil {
		t.Fatalf("SetApprovalMode: %v", err)
	}
	stub := registerPermStub(t, "async_exec", PermExec, "background ok")
	completed := make(chan Completed, 1)
	if _, err := bus.Subscribe(context.Background(), b, string(EventCompleted), func(_ context.Context, e bus.Event[Completed]) error {
		completed <- e.Payload
		return nil
	}); err != nil {
		t.Fatalf("Subscribe completed: %v", err)
	}
	call := ai.ToolCall{CallID: "c-async", Name: stub.def.Name, Arguments: `{"command": "sleep", "async": true}`}

	done := runPending(t, ex, call)
	if _, err := ex.ResolveApproval(call.CallID, ApprovalDecision{Approved: false}); err != nil {
		t.Fatalf("resolve: %v", err)
	}
	res := awaitResult(t, done)
	if res.IsAsync() || !strings.HasPrefix(res.Result.Output, "error:") {
		t.Errorf("denied async call = %+v, want an error result instead of an async handoff", res)
	}
	select {
	case c := <-completed:
		t.Errorf("denied async call still ran in the background: %+v", c)
	case <-time.After(50 * time.Millisecond):
	}
	select {
	case args := <-stub.args:
		t.Errorf("denied async call executed the tool: %s", args)
	default:
	}

	call.CallID = "c-async-2"
	done = runPending(t, ex, call)
	if _, err := ex.ResolveApproval(call.CallID, ApprovalDecision{Approved: true}); err != nil {
		t.Fatalf("second resolve: %v", err)
	}
	res = awaitResult(t, done)
	if !res.IsAsync() {
		t.Fatalf("approved async call = %+v, want async invocation ID", res)
	}
	inv := res.AsyncInvocationID
	select {
	case c := <-completed:
		if c.InvocationID != inv || c.CallID != call.CallID || c.Failed || c.Output != "background ok" {
			t.Errorf("completion = %+v, want %s for %s", c, inv, call.CallID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("approved async call never completed")
	}
}

func TestApprovalCancelDropsPending(t *testing.T) {
	stub := registerPermStub(t, "cancel_read", PermRead, "read")
	ex := newApprovalExecutor(t, ApprovalAsk)
	call := stubCall(stub, "c-cancel")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan RunResult, 1)
	go func() { done <- ex.Run(ctx, call) }()
	deadline := time.Now().Add(2 * time.Second)
	for !hasPending(ex, call.CallID) {
		if time.Now().After(deadline) {
			t.Fatal("call never parked as a pending approval")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	res := awaitResult(t, done)
	if !strings.Contains(res.Result.Output, "context canceled") {
		t.Errorf("ToolResult = %+v, want the cancellation error", res)
	}
	if pending := ex.PendingApprovals(); len(pending) != 0 {
		t.Errorf("approvals still pending after cancel: %+v", pending)
	}
	if _, err := ex.ResolveApproval(call.CallID, ApprovalDecision{Approved: true}); !errors.Is(err, ErrApprovalNotFound) {
		t.Errorf("late resolve error = %v, want ErrApprovalNotFound", err)
	}
	select {
	case args := <-stub.args:
		t.Errorf("canceled call executed the tool: %s", args)
	default:
	}
}

// TestApprovalSkipsInvalidCalls: a call that fails validation never reaches
// the gate — the model gets the validation error, the user sees no prompt.
func TestApprovalSkipsInvalidCalls(t *testing.T) {
	stub := registerPermStub(t, "invalid_exec", PermExec, "ran")
	ex := newApprovalExecutor(t, ApprovalAsk)
	ctx := WithApprovalObserver(context.Background(), ApprovalObserver{
		OnRequested: func(ApprovalRequest) { t.Error("invalid call reached the approval gate") },
	})
	res := ex.Run(ctx, ai.ToolCall{
		CallID: "c-invalid", Name: stub.def.Name, Arguments: `{"command": "x", "bogus": 1}`,
	})
	if !strings.HasPrefix(res.Result.Output, "error:") || !strings.Contains(res.Result.Output, "invalid arguments") {
		t.Errorf("ToolResult = %q, want the validation error", res.Result.Output)
	}
	if pending := ex.PendingApprovals(); len(pending) != 0 {
		t.Errorf("invalid call parked as pending: %+v", pending)
	}
}

func TestSetApprovalModeReleasesPending(t *testing.T) {
	exec := registerPermStub(t, "release_exec", PermExec, "exec ok")
	ex := newApprovalExecutor(t, ApprovalWrite)
	call := stubCall(exec, "c-release")

	// A stricter mode leaves the parked request untouched.
	done := runPending(t, ex, call)
	if err := ex.SetApprovalMode(ApprovalAsk); err != nil {
		t.Fatalf("SetApprovalMode(ask): %v", err)
	}
	if !hasPending(ex, call.CallID) {
		t.Fatal("stricter mode dropped the parked request")
	}

	// A mode that auto-approves the tier releases it without a resolver.
	if err := ex.SetApprovalMode(ApprovalYolo); err != nil {
		t.Fatalf("SetApprovalMode(yolo): %v", err)
	}
	if res := awaitResult(t, done); res.Result.Output != "exec ok" {
		t.Errorf("released call output = %q, want the tool to run", res.Result.Output)
	}
	if got := ex.RememberedTools(); len(got) != 0 {
		t.Errorf("mode switch remembered a decision: %v", got)
	}
	if err := ex.SetApprovalMode("bogus"); !errors.Is(err, ErrInvalidApprovalMode) {
		t.Errorf("SetApprovalMode(bogus) error = %v, want ErrInvalidApprovalMode", err)
	}
	if got := ex.ApprovalMode(); got != ApprovalYolo {
		t.Errorf("mode after a rejected switch = %q, want %q", got, ApprovalYolo)
	}
}

func TestCancelApprovalsDeniesPending(t *testing.T) {
	stub := registerPermStub(t, "teardown_read", PermRead, "read")
	ex := newApprovalExecutor(t, ApprovalAsk)
	call := stubCall(stub, "c-teardown")

	done := runPending(t, ex, call)
	ex.CancelApprovals("agent session deleted")
	if res := awaitResult(t, done); !strings.Contains(res.Result.Output, "agent session deleted") {
		t.Errorf("ToolResult = %+v, want the teardown denial", res)
	}
	select {
	case args := <-stub.args:
		t.Errorf("cancelled call executed the tool: %s", args)
	default:
	}
	if pending := ex.PendingApprovals(); len(pending) != 0 {
		t.Errorf("approvals still pending after teardown: %+v", pending)
	}
	if got := ex.RememberedTools(); len(got) != 0 {
		t.Errorf("teardown remembered a decision: %v", got)
	}
	ex.CancelApprovals("nothing left") // idempotent
}
