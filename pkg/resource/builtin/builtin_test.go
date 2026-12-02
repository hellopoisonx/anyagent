package builtin_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"anyagent/pkg/ai"
	"anyagent/pkg/bus"
	"anyagent/pkg/resource"
	"anyagent/pkg/resource/builtin"
)

func resolve(ctx context.Context, raw string) (resource.Result, error) {
	link, err := resource.Parse(raw)
	if err != nil {
		return resource.Result{}, err
	}
	return resource.ResolveLink(ctx, link)
}

func writeLink(ctx context.Context, raw, content string) (resource.Result, error) {
	link, err := resource.Parse(raw)
	if err != nil {
		return resource.Result{}, err
	}
	return resource.WriteLink(ctx, link, content)
}

func TestBuiltinsRegistered(t *testing.T) {
	got := resource.Types()
	for _, want := range []string{resource.TypeAgent, resource.TypeFile, resource.TypeTime} {
		if !slices.Contains(got, want) {
			t.Errorf("resource.Types() = %v, missing %q", got, want)
		}
	}
}

func TestFileResolver(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(dir, "leak.txt")); err != nil {
		t.Fatal(err)
	}

	ctx := resource.WithWorkspace(context.Background(), dir)

	if _, err := writeLink(ctx, "file://sub/note.txt", "line1\nline2\nline3\nline4"); err != nil {
		t.Fatalf("Write file:// error = %v", err)
	}
	res, err := resolve(ctx, "file://sub/note.txt?offset=2&limit=2")
	if err != nil {
		t.Fatalf("Resolve file:// error = %v", err)
	}
	if res.Content != "line2\nline3" || res.Meta["kind"] != "file" {
		t.Errorf("Resolve file:// = %+v", res)
	}

	absLink := "file://" + filepath.Join(dir, "sub", "note.txt")
	absRes, err := resolve(ctx, absLink)
	if err != nil || !strings.Contains(absRes.Content, "line1") {
		t.Fatalf("Resolve abs inside workspace = (%+v, %v)", absRes, err)
	}

	dirRes, err := resolve(ctx, "file://sub")
	if err != nil || dirRes.Content != "note.txt" || dirRes.Meta["kind"] != "dir" {
		t.Errorf("Resolve dir = (%+v, %v)", dirRes, err)
	}

	recRes, err := resolve(ctx, "file://.?recursive=true&depth=2")
	if err != nil || !strings.Contains(recRes.Content, filepath.Join("sub", "note.txt")) {
		t.Errorf("Resolve recursive = (%+v, %v)", recRes, err)
	}

	for _, bad := range []string{
		"file://../escape.txt",
		"file://" + outsideFile,
		"file://leak.txt",
	} {
		if _, err := resolve(ctx, bad); !errors.Is(err, resource.ErrInvalidLink) {
			t.Errorf("workspace escape %q err = %v, want ErrInvalidLink", bad, err)
		}
	}
	if _, err := resolve(ctx, "file://missing.txt"); !errors.Is(err, resource.ErrNotFound) {
		t.Errorf("missing file err = %v, want ErrNotFound", err)
	}
}

func TestFileGrepAndGlobSkipEscapingSymlinks(t *testing.T) {
	ws := t.TempDir()
	outside := t.TempDir()
	secretPath := filepath.Join(outside, "secret.txt")
	if err := os.WriteFile(secretPath, []byte("TOP_SECRET_TOKEN\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ws, "safe.txt"), []byte("SAFE_TOKEN\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(secretPath, filepath.Join(ws, "leak.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "missing.txt"), filepath.Join(ws, "dangling.txt")); err != nil {
		t.Fatal(err)
	}

	ctx := resource.WithWorkspace(context.Background(), ws)

	rootLink, err := resource.Parse("file://.")
	if err != nil {
		t.Fatal(err)
	}
	grepRes, err := resource.GrepLink(ctx, rootLink, resource.GrepRequest{Pattern: "TOKEN"})
	if err != nil {
		t.Fatalf("GrepLink(file://.) error = %v", err)
	}
	if strings.Contains(grepRes.Content, "TOP_SECRET_TOKEN") || strings.Contains(grepRes.Content, "leak.txt") {
		t.Fatalf("Grep leaked outside symlink target:\n%s", grepRes.Content)
	}
	if !strings.Contains(grepRes.Content, "SAFE_TOKEN") {
		t.Fatalf("Grep missed in-workspace file:\n%s", grepRes.Content)
	}

	leakLink, err := resource.Parse("file://leak.txt")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resource.GrepLink(ctx, leakLink, resource.GrepRequest{Pattern: "TOKEN"}); !errors.Is(err, resource.ErrInvalidLink) {
		t.Errorf("direct Grep on escaping symlink err = %v, want ErrInvalidLink", err)
	}

	globRes, err := resource.GlobLink(ctx, rootLink, resource.GlobRequest{Pattern: "*.txt"})
	if err != nil {
		t.Fatalf("GlobLink(file://.) error = %v", err)
	}
	if strings.Contains(globRes.Content, "leak.txt") || strings.Contains(globRes.Content, "dangling.txt") {
		t.Errorf("Glob included escaping/dangling symlinks:\n%s", globRes.Content)
	}
	if globRes.Content != "safe.txt" {
		t.Errorf("Glob content = %q, want safe.txt", globRes.Content)
	}
}

func TestAgentResolver(t *testing.T) {
	if _, err := writeLink(context.Background(), "agent://agt-2", "hi"); !errors.Is(err, resource.ErrUnavailable) {
		t.Fatalf("Write without bus err = %v, want ErrUnavailable", err)
	}

	b := bus.New()
	defer b.Close()

	received := make(chan bus.Event[resource.AgentMessage], 2)
	if _, err := bus.Subscribe(context.Background(), b, string(resource.EventAgentMessage), func(_ context.Context, e bus.Event[resource.AgentMessage]) error {
		received <- e
		return nil
	}); err != nil {
		t.Fatalf("bus.Subscribe error = %v", err)
	}

	ctx := resource.WithAgentID(resource.WithBus(context.Background(), b), "agt-1")
	if _, err := writeLink(ctx, "agent://agt-2/review", "check diff"); err != nil {
		t.Fatalf("Write agent:// error = %v", err)
	}
	if _, err := writeLink(ctx, "agent://agt-2/ping", "alive?"); err != nil {
		t.Fatalf("Write second agent:// error = %v", err)
	}

	select {
	case ev := <-received:
		if ev.Seq == 0 || ev.AgentID != "agt-2" || ev.Payload.From != "agt-1" || ev.Payload.Topic != "review" || ev.Payload.Content != "check diff" {
			t.Errorf("bus event = %+v", ev)
		}
		if msg := ev.Payload.Message(); msg.Role != ai.RoleNotification || !strings.Contains(msg.Content, "check diff") {
			t.Errorf("AgentMessage.Message() = %+v", msg)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("agent message event not received on bus")
	}

	res, err := resolve(ctx, "agent://agt-2/review")
	if err != nil {
		t.Fatalf("Resolve agent:// error = %v", err)
	}
	if res.Meta["count"] != 1 || !strings.Contains(res.Content, "check diff") || strings.Contains(res.Content, "alive?") {
		t.Errorf("filtered Resolve = %+v", res)
	}

	allRes, err := resolve(ctx, "agent://agt-2?limit=1")
	if err != nil || allRes.Meta["count"] != 1 || !strings.Contains(allRes.Content, "alive?") {
		t.Errorf("limited Resolve = (%+v, %v)", allRes, err)
	}

	emptyLink, err := resource.Parse("agent://agt-empty")
	if err != nil {
		t.Fatal(err)
	}
	emptyGrep, err := resource.GrepLink(ctx, emptyLink, resource.GrepRequest{Pattern: "anything"})
	if err != nil || emptyGrep.Content != "(no matches)" || emptyGrep.Meta["matches"] != 0 {
		t.Errorf("empty agent Grep = (%+v, %v), want (no matches) with matches=0", emptyGrep, err)
	}
}

func TestAgentMailboxObservesDirectBusPublish(t *testing.T) {
	b := bus.New()
	defer b.Close()

	detach, err := builtin.AttachMailbox(b)
	if err != nil {
		t.Fatalf("AttachMailbox error = %v", err)
	}
	defer detach()

	ctx := resource.WithScope(context.Background(), resource.Scope{
		AgentID: "agt-reader",
		Bus:     b,
	})
	seq, err := bus.Publish(ctx, b, resource.EventAgentMessage, "agt-direct", resource.AgentMessage{
		From:    "remote-worker",
		To:      "agt-direct",
		Topic:   "sync",
		Content: "delivered over bus",
	})
	if err != nil {
		t.Fatalf("bus.Publish error = %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		res, err := resolve(ctx, "agent://agt-direct/sync")
		if err != nil {
			t.Fatalf("Resolve agent:// error = %v", err)
		}
		if res.Meta["count"] == 1 && strings.Contains(res.Content, "delivered over bus") && strings.Contains(res.Content, "remote-worker") {
			entries, ok := res.Meta["messages"].([]builtin.MailboxEntry)
			if !ok || len(entries) != 1 || entries[0].Seq != seq {
				t.Fatalf("messages meta = %#v, want seq=%d", res.Meta["messages"], seq)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("direct bus.Publish not observed by agent:// Resolve: %+v", res)
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Auto-attachment via first Resolve also observes subsequent direct publishes.
	detach()
	detach() // idempotent

	if _, err := resolve(ctx, "agent://agt-auto"); err != nil {
		t.Fatalf("initial auto-attach Resolve error = %v", err)
	}
	if _, err := bus.Publish(ctx, b, resource.EventAgentMessage, "agt-auto", resource.AgentMessage{
		From:    "peer",
		To:      "agt-auto",
		Content: "after auto-attach",
	}); err != nil {
		t.Fatalf("bus.Publish auto-attach error = %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for {
		res, err := resolve(ctx, "agent://agt-auto")
		if err != nil {
			t.Fatalf("Resolve agt-auto error = %v", err)
		}
		if res.Meta["count"] == 1 && strings.Contains(res.Content, "after auto-attach") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("auto-attached mailbox did not observe direct publish: %+v", res)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

type readOnlyStubResolver struct{ typ string }

func (r readOnlyStubResolver) Type() string { return r.typ }
func (r readOnlyStubResolver) Resolve(_ context.Context, link resource.Link) (resource.Result, error) {
	return resource.Result{Link: link}, nil
}

func TestTimeResolver(t *testing.T) {
	specRes, err := resolve(context.Background(), "time://2026-11-27T12:00:00Z/agent://agt-2?topic=check")
	if err != nil {
		t.Fatalf("Resolve time spec error = %v", err)
	}
	if specRes.Meta["target"] != "agent://agt-2?topic=check" {
		t.Errorf("spec meta = %+v", specRes.Meta)
	}
	if _, err := resolve(context.Background(), "time://delivery/dlv_missing"); !errors.Is(err, resource.ErrUnavailable) {
		t.Errorf("Resolve delivery without scheduler/bus err = %v, want ErrUnavailable", err)
	}
	if _, err := writeLink(context.Background(), "time://+10ms/agent://agt-dst", "no-bus"); !errors.Is(err, resource.ErrUnavailable) {
		t.Errorf("Write time:// without scheduler/bus err = %v, want ErrUnavailable", err)
	}

	b := bus.New()
	ctx := resource.WithAgentID(resource.WithBus(context.Background(), b), "agt-src")

	agentCh := make(chan resource.AgentMessage, 1)
	if _, err := bus.Subscribe(context.Background(), b, string(resource.EventAgentMessage), func(_ context.Context, e bus.Event[resource.AgentMessage]) error {
		agentCh <- e.Payload
		return nil
	}); err != nil {
		t.Fatalf("bus.Subscribe agent error = %v", err)
	}

	scheduled, err := writeLink(ctx, "time://+20ms/agent://agt-dst?topic=remind", "run tests")
	if err != nil {
		t.Fatalf("Write time:// error = %v", err)
	}
	handle := scheduled.Link.Raw
	if !strings.HasPrefix(handle, "time://delivery/dlv_") {
		t.Fatalf("unexpected handle %q", handle)
	}

	select {
	case msg := <-agentCh:
		if msg.To != "agt-dst" || msg.Topic != "remind" || msg.Content != "run tests" {
			t.Errorf("delivered message = %+v", msg)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed agent delivery did not arrive within 2s")
	}

	slashHandle := "time:///" + strings.TrimPrefix(handle, "time://")
	deadline := time.Now().Add(2 * time.Second)
	for {
		status, err := resolve(ctx, slashHandle)
		if err != nil {
			t.Fatalf("Resolve handle error = %v", err)
		}
		if status.Meta["status"] == builtin.DeliveryDelivered {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("delivery status stayed %v, want delivered", status.Meta["status"])
		}
		time.Sleep(5 * time.Millisecond)
	}

	timeCh := make(chan resource.TimeDelivered, 1)
	if _, err := bus.Subscribe(context.Background(), b, string(resource.EventTimeDelivered), func(_ context.Context, e bus.Event[resource.TimeDelivered]) error {
		timeCh <- e.Payload
		return nil
	}); err != nil {
		t.Fatalf("bus.Subscribe time error = %v", err)
	}
	if _, err := writeLink(ctx, "time://after/15ms", "self-tick"); err != nil {
		t.Fatalf("Write bus-only time:// error = %v", err)
	}
	select {
	case td := <-timeCh:
		if td.Content != "self-tick" {
			t.Errorf("TimeDelivered = %+v", td)
		}
		if msg := td.Message(); msg.Role != ai.RoleNotification || !strings.Contains(msg.Content, "self-tick") {
			t.Errorf("TimeDelivered.Message() = %+v", msg)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("time.delivered event did not arrive")
	}

	sched := builtin.NewScheduler()
	defer sched.Close()
	schedCtx := builtin.WithScheduler(ctx, sched)
	longRes, err := writeLink(schedCtx, "time://+1h?to=agent://agt-dst", "later")
	if err != nil {
		t.Fatalf("Write long time:// error = %v", err)
	}
	id, _ := longRes.Meta["id"].(string)
	if !sched.Cancel(id) {
		t.Fatal("Cancel returned false for pending delivery")
	}
	cancelled, err := resolve(schedCtx, longRes.Link.Raw)
	if err != nil || cancelled.Meta["status"] != builtin.DeliveryCancelled {
		t.Errorf("cancelled status = (%+v, %v)", cancelled, err)
	}

	if err := b.Close(); err != nil {
		t.Fatalf("bus Close error = %v", err)
	}
	if _, err := writeLink(ctx, "time://+10ms/agent://agt-dst", "after close"); !errors.Is(err, resource.ErrUnavailable) {
		t.Errorf("Write after bus Close err = %v, want ErrUnavailable", err)
	}

	const roScheme = "ro_time_target_test"
	if _, ok := resource.Lookup(roScheme); !ok {
		resource.Register(readOnlyStubResolver{typ: roScheme})
	}
	if _, err := writeLink(ctx, "time://+5ms/"+roScheme+"://c1", "x"); !errors.Is(err, resource.ErrReadOnly) {
		t.Errorf("read-only target err = %v, want ErrReadOnly", err)
	}
	if _, err := writeLink(ctx, "time://+5ms/unknown://x", "x"); !errors.Is(err, resource.ErrUnknownType) {
		t.Errorf("unknown target err = %v, want ErrUnknownType", err)
	}
	if _, err := writeLink(ctx, "time://not-a-time/agent://agt-dst", "x"); !errors.Is(err, resource.ErrInvalidLink) {
		t.Errorf("bad time spec err = %v, want ErrInvalidLink", err)
	}
}
