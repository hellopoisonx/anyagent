package checkpoint

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"anyagent/pkg/bus"
	"anyagent/pkg/ctxmgr/event"
)

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func awaitEvent[T any](t *testing.T, ch <-chan T, desc string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
		var zero T
		return zero
	}
}

func subscribeEvents[T any](t *testing.T, ctx context.Context, b *bus.Bus, evType bus.Type) chan bus.Event[T] {
	t.Helper()
	ch := make(chan bus.Event[T], 8)
	if _, err := bus.Subscribe(ctx, b, string(evType), func(_ context.Context, e bus.Event[T]) error {
		ch <- e
		return nil
	}); err != nil {
		t.Fatalf("Subscribe(%s): %v", evType, err)
	}
	return ch
}

func (s *Service) pendingCheckpointID(tenantID string) uint64 {
	s.mu.Lock()
	lane := s.lanes[tenantID]
	s.mu.Unlock()
	if lane == nil {
		return 0
	}
	lane.mu.Lock()
	defer lane.mu.Unlock()
	if lane.latestPending == nil {
		return 0
	}
	return lane.latestPending.ev.CheckpointID
}

func (s *Service) hasLane(tenantID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.lanes[tenantID]
	return ok
}

type stubBackend struct {
	checkpointFn func(ctx context.Context, target Target, meta UploadMeta) (Stored, error)
	restoreFn    func(ctx context.Context, target Target) (Restored, bool, error)
	stageFn      func(ctx context.Context, target Target, generation uint64) (StagedRestore, bool, error)
}

func (b stubBackend) Checkpoint(ctx context.Context, target Target, meta UploadMeta) (Stored, error) {
	if b.checkpointFn != nil {
		return b.checkpointFn(ctx, target, meta)
	}
	return Stored{}, nil
}

func (b stubBackend) Restore(ctx context.Context, target Target) (Restored, bool, error) {
	if b.restoreFn != nil {
		return b.restoreFn(ctx, target)
	}
	return Restored{}, false, nil
}

func (b stubBackend) Stage(ctx context.Context, target Target, generation uint64) (StagedRestore, bool, error) {
	if b.stageFn != nil {
		return b.stageFn(ctx, target, generation)
	}
	return StagedRestore{}, false, nil
}

func TestCheckpointServiceEndToEndAndCoalescing(t *testing.T) {
	store, getObj := newTestSeaweedStoreWithLookup(t, "/anyagent-ckpts")

	var (
		callsMu   sync.Mutex
		runscArgs [][]string
		imageDirs []string
		gateFirst = make(chan struct{})
		hitFirst  = make(chan struct{})
		firstOnce sync.Once
	)
	dumper := NewRunscDumper(RunscConfig{
		Binary:      "runsc",
		RootArgs:    []string{"--root=/run/containerd/runsc/k8s.io"},
		WorkDir:     t.TempDir(),
		Compression: "none",
		Runner: func(_ context.Context, name string, args ...string) ([]byte, error) {
			if name != "runsc" {
				t.Errorf("binary = %q, want runsc", name)
			}
			firstOnce.Do(func() {
				close(hitFirst)
				<-gateFirst
			})
			var imgDir string
			for _, a := range args {
				if after, ok := strings.CutPrefix(a, "--image-path="); ok {
					imgDir = after
				}
			}
			if err := os.MkdirAll(imgDir, 0o755); err != nil {
				return nil, err
			}
			if err := os.WriteFile(filepath.Join(imgDir, "checkpoint.img"), []byte("kernel-state"), 0o600); err != nil {
				return nil, err
			}
			if err := os.WriteFile(filepath.Join(imgDir, "pages.img"), []byte("non-zero-pages"), 0o600); err != nil {
				return nil, err
			}
			callsMu.Lock()
			runscArgs = append(runscArgs, append([]string(nil), args...))
			imageDirs = append(imageDirs, imgDir)
			callsMu.Unlock()
			return []byte("ok"), nil
		},
	})

	backend, err := NewLocalBackend(LocalBackendConfig{Dumper: dumper, Store: store})
	if err != nil {
		t.Fatalf("NewLocalBackend: %v", err)
	}
	svc, err := NewService(Options{
		Backend: backend,
		TargetResolver: func(_ context.Context, tenantID, agentID string) (Target, error) {
			return Target{TenantID: tenantID, AgentID: agentID, ContainerID: "gvisor-sandbox-" + tenantID}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer svc.Close()

	buses := bus.NewManager()
	defer buses.Close()
	svc.AttachManager(buses)

	ctx := context.Background()
	tb := buses.Bus("acme")
	storedCh := subscribeEvents[Stored](t, ctx, tb, EventStored)

	if _, err := bus.Publish(ctx, tb, event.EventContextCheckpointed, "agt-1", event.ContextCheckpointed{
		CheckpointID: 1, OpType: event.OpSystem,
	}); err != nil {
		t.Fatalf("Publish checkpoint #1: %v", err)
	}
	awaitEvent(t, hitFirst, "first runsc invocation")

	for id := uint64(2); id <= 4; id++ {
		if _, err := bus.Publish(ctx, tb, event.EventContextCheckpointed, "agt-1", event.ContextCheckpointed{
			CheckpointID: id, OpType: event.OpUser, Head: id == 4,
		}); err != nil {
			t.Fatalf("Publish checkpoint #%d: %v", id, err)
		}
	}
	waitForCondition(t, 2*time.Second, "pending checkpoint #4 coalesced", func() bool {
		return svc.pendingCheckpointID("acme") == 4
	})
	close(gateFirst)

	stored := []Stored{
		awaitEvent(t, storedCh, "stored checkpoint #1").Payload,
		awaitEvent(t, storedCh, "stored checkpoint #4").Payload,
	}
	if stored[0].CheckpointID != 1 || stored[1].CheckpointID != 4 {
		t.Fatalf("stored CheckpointIDs = [%d, %d], want [1, 4]", stored[0].CheckpointID, stored[1].CheckpointID)
	}
	if stored[1].OpType != event.OpUser {
		t.Errorf("stored[1].OpType = %q, want %q", stored[1].OpType, event.OpUser)
	}

	callsMu.Lock()
	if len(runscArgs) != 2 {
		t.Fatalf("runsc call count = %d, want 2", len(runscArgs))
	}
	if imageDirs[0] == imageDirs[1] {
		t.Errorf("runsc reused --image-path %q across checkpoints", imageDirs[0])
	}
	for i, args := range runscArgs {
		for _, wantFlag := range []string{
			"--root=/run/containerd/runsc/k8s.io", "checkpoint",
			"--leave-running", "--exclude-committed-zero-pages",
			"--compression=none", "gvisor-sandbox-acme",
		} {
			if !slices.Contains(args, wantFlag) {
				t.Errorf("runsc call %d args %v missing %q", i, args, wantFlag)
			}
		}
	}
	callsMu.Unlock()

	rawTar := getObj("/anyagent-ckpts/acme/agt-1/ckpt-000004.tar.gz")
	if len(rawTar) == 0 {
		t.Fatal("missing uploaded ckpt-000004.tar.gz in SeaweedFS")
	}
	files := readTarGZ(t, rawTar)
	if string(files["memory/checkpoint.img"]) != "kernel-state" || string(files["memory/pages.img"]) != "non-zero-pages" {
		t.Fatalf("tar.gz entries = %v, want memory/checkpoint.img and memory/pages.img", files)
	}

	var latest LatestManifest
	if err := json.Unmarshal(getObj("/anyagent-ckpts/acme/agt-1/latest.json"), &latest); err != nil {
		t.Fatalf("decode latest.json: %v", err)
	}
	if latest.CheckpointID != 4 || latest.ContainerID != "gvisor-sandbox-acme" {
		t.Errorf("latest.json = %+v, want checkpoint 4 for gvisor-sandbox-acme", latest)
	}
	waitForCondition(t, 2*time.Second, "idle lane deleted", func() bool { return !svc.hasLane("acme") })
}

func TestCloseTenantPreservesActiveLaneSerialization(t *testing.T) {
	ctx := context.Background()
	var (
		inFlight      atomic.Int32
		maxConcurrent atomic.Int32
		hitFirst      = make(chan struct{})
		gateFirst     = make(chan struct{})
		firstOnce     sync.Once
	)
	svc, err := NewService(Options{
		Backend: stubBackend{
			checkpointFn: func(_ context.Context, target Target, meta UploadMeta) (Stored, error) {
				cur := inFlight.Add(1)
				defer inFlight.Add(-1)
				for prev := maxConcurrent.Load(); cur > prev; prev = maxConcurrent.Load() {
					if maxConcurrent.CompareAndSwap(prev, cur) {
						break
					}
				}
				if meta.CheckpointID == 1 {
					firstOnce.Do(func() { close(hitFirst); <-gateFirst })
				}
				return Stored{
					ImageMeta:   ImageMeta{CheckpointID: meta.CheckpointID, OpType: meta.OpType},
					ContainerID: target.ContainerID,
				}, nil
			},
		},
		TargetResolver: func(_ context.Context, tenantID, agentID string) (Target, error) {
			return Target{TenantID: tenantID, AgentID: agentID, ContainerID: "cid-" + tenantID}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()

	b1 := bus.New()
	defer b1.Close()
	unsub1 := svc.AttachTenant("t-serial", b1)

	if _, err := bus.Publish(ctx, b1, event.EventContextCheckpointed, "a1", event.ContextCheckpointed{CheckpointID: 1, OpType: event.OpUser}); err != nil {
		t.Fatal(err)
	}
	awaitEvent(t, hitFirst, "checkpoint #1")

	if _, err := bus.Publish(ctx, b1, event.EventContextCheckpointed, "a1", event.ContextCheckpointed{CheckpointID: 2, OpType: event.OpUser}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, "pending #2 queued", func() bool { return svc.pendingCheckpointID("t-serial") == 2 })

	// CloseTenant clears pending #2 but keeps the running lane so reattach stays serialized.
	svc.CloseTenant("t-serial")
	if svc.pendingCheckpointID("t-serial") != 0 || !svc.hasLane("t-serial") {
		t.Fatalf("after CloseTenant: pending=%d hasLane=%v, want 0/true", svc.pendingCheckpointID("t-serial"), svc.hasLane("t-serial"))
	}

	b2 := bus.New()
	defer b2.Close()
	svc.AttachTenant("t-serial", b2)
	unsub1()
	if svc.tenantBus("t-serial") != b2 {
		t.Fatal("stale unsub detached newer tenant bus")
	}

	storedCh := subscribeEvents[Stored](t, ctx, b2, EventStored)

	if _, err := bus.Publish(ctx, b2, event.EventContextCheckpointed, "a1", event.ContextCheckpointed{CheckpointID: 3, OpType: event.OpModel}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, "pending #3 queued on active lane", func() bool { return svc.pendingCheckpointID("t-serial") == 3 })
	close(gateFirst)

	if st := awaitEvent(t, storedCh, "#3 on reattached bus").Payload; st.CheckpointID != 3 {
		t.Fatalf("b2 EventStored CheckpointID = %d, want 3", st.CheckpointID)
	}
	if maxConcurrent.Load() != 1 {
		t.Fatalf("max concurrent checkpoints = %d, want 1", maxConcurrent.Load())
	}
	waitForCondition(t, 2*time.Second, "idle lane cleaned up", func() bool { return !svc.hasLane("t-serial") })
}

func TestScheduleCloseNoWaitGroupRace(t *testing.T) {
	svc, err := NewService(Options{
		Backend: stubBackend{},
		TargetResolver: func(_ context.Context, tenantID, agentID string) (Target, error) {
			return Target{TenantID: tenantID, AgentID: agentID, ContainerID: "cid-" + tenantID}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	b := bus.New()
	defer b.Close()
	svc.AttachTenant("race-t", b)

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			svc.schedule("race-t", b, pendingJob{
				agentID: "a1",
				ev:      event.ContextCheckpointed{CheckpointID: id, OpType: event.OpUser},
			})
		}(uint64(i + 1))
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()
}

func TestCheckpointAndRestoreFailureEvents(t *testing.T) {
	ctx := context.Background()
	var (
		mu         sync.Mutex
		resolveErr error
	)
	setResolveErr := func(err error) { mu.Lock(); resolveErr = err; mu.Unlock() }

	svc, err := NewService(Options{
		Backend: stubBackend{
			checkpointFn: func(_ context.Context, _ Target, _ UploadMeta) (Stored, error) {
				return Stored{}, errors.New("seaweedfs unavailable")
			},
			restoreFn: func(_ context.Context, _ Target) (Restored, bool, error) {
				return Restored{ImageMeta: ImageMeta{CheckpointID: 42}}, false, errors.New("runsc restore failed")
			},
			stageFn: func(_ context.Context, _ Target, _ uint64) (StagedRestore, bool, error) {
				return StagedRestore{ImageMeta: ImageMeta{CheckpointID: 9}}, false, errors.New("stage disk full")
			},
		},
		TargetResolver: func(_ context.Context, tenantID, agentID string) (Target, error) {
			mu.Lock()
			err := resolveErr
			mu.Unlock()
			if err != nil {
				return Target{}, err
			}
			return Target{TenantID: tenantID, AgentID: agentID, ContainerID: "cid-" + tenantID}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	defer svc.Close()

	b := bus.New()
	defer b.Close()
	svc.AttachTenant("t-fail", b)

	failedCh := subscribeEvents[Failed](t, ctx, b, EventFailed)
	restoreFailedCh := subscribeEvents[RestoreFailed](t, ctx, b, EventRestoreFailed)

	for _, tc := range []struct {
		name, agent, corr, wantCID, wantErr string
		id                                  uint64
		op                                  event.OpType
		resolveErr                          error
	}{
		{"resolver", "agt-1", "corr-ckpt-resolve", "", "pod not scheduled", 11, event.OpUser, errors.New("pod not scheduled")},
		{"backend", "agt-2", "corr-ckpt-backend", "cid-t-fail", "seaweedfs unavailable", 12, event.OpModel, nil},
	} {
		setResolveErr(tc.resolveErr)
		if _, err := bus.Publish(ctx, b, event.EventContextCheckpointed, tc.agent, event.ContextCheckpointed{
			CheckpointID: tc.id, OpType: tc.op, Head: true, CorrelationID: tc.corr,
		}); err != nil {
			t.Fatal(err)
		}
		ev := awaitEvent(t, failedCh, "EventFailed ("+tc.name+")")
		if ev.AgentID != tc.agent || ev.CorrelationID != tc.corr || ev.Payload.CheckpointID != tc.id ||
			ev.Payload.OpType != tc.op || ev.Payload.ContainerID != tc.wantCID || !strings.Contains(ev.Payload.Error, tc.wantErr) {
			t.Errorf("EventFailed (%s) = %+v", tc.name, ev)
		}
	}

	for _, tc := range []struct {
		name, agent, corr, cid, wantErr string
		wantID                          uint64
		resolveErr                      error
		call                            func(context.Context, Target) (bool, error)
	}{
		{"restore-resolver", "agt-3", "corr-restore-resolve", "", "sandbox missing", 0, errors.New("sandbox missing"),
			func(c context.Context, tgt Target) (bool, error) { _, f, e := svc.RestoreTarget(c, tgt); return f, e }},
		{"restore-backend", "agt-4", "corr-restore-backend", "cid-explicit", "runsc restore failed", 42, nil,
			func(c context.Context, tgt Target) (bool, error) { _, f, e := svc.RestoreTarget(c, tgt); return f, e }},
		{"stage-backend", "agt-5", "corr-stage-backend", "cid-stage", "stage disk full", 9, nil,
			func(c context.Context, tgt Target) (bool, error) { _, f, e := svc.StageTarget(c, tgt, 2); return f, e }},
	} {
		setResolveErr(tc.resolveErr)
		if found, err := tc.call(bus.WithCorrelationID(ctx, tc.corr), Target{TenantID: "t-fail", AgentID: tc.agent, ContainerID: tc.cid}); err == nil || found {
			t.Fatalf("%s = (found=%v, err=%v), want (false, err)", tc.name, found, err)
		}
		ev := awaitEvent(t, restoreFailedCh, "EventRestoreFailed ("+tc.name+")")
		if ev.AgentID != tc.agent || ev.CorrelationID != tc.corr || ev.Payload.CheckpointID != tc.wantID ||
			ev.Payload.ContainerID != tc.cid || !strings.Contains(ev.Payload.Error, tc.wantErr) {
			t.Errorf("EventRestoreFailed (%s) = %+v", tc.name, ev)
		}
	}
}
