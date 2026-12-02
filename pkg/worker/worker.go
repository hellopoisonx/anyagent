package worker

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"anyagent/pkg/bus"
	"anyagent/pkg/webproto/rpc"
)

type workerMetrics struct {
	requests metric.Int64Counter
	duration metric.Float64Histogram
}

func newWorkerMetrics(m metric.Meter) workerMetrics {
	requests, _ := m.Int64Counter("anyagent.worker.requests", metric.WithDescription("Total tenant worker bus operations handled"))
	duration, _ := m.Float64Histogram("anyagent.worker.request.duration", metric.WithUnit("s"), metric.WithDescription("Tenant worker bus operation duration"))
	return workerMetrics{
		requests: requests,
		duration: duration,
	}
}

type Option func(*Service)

// WithWorkspaceRoot confines session workspaces to root. Empty requested
// workspaces default to root; relative paths resolve within root; paths
// escaping root (including via symlinks) are rejected.
func WithWorkspaceRoot(root string) Option {
	return func(s *Service) {
		s.workspaceRoot = strings.TrimSpace(root)
	}
}

// WithBusServerOptions forwards additional bus.ServerOption values (such as
// bearer token auth or CloseTenant gating) when constructing a worker HTTP
// server via NewHTTPServer.
func WithBusServerOptions(opts ...bus.ServerOption) Option {
	return func(s *Service) {
		for _, opt := range opts {
			if opt != nil {
				s.busServerOpts = append(s.busServerOpts, opt)
			}
		}
	}
}

type Service struct {
	tenantID      string
	bus           *bus.Bus
	workspaceRoot string
	busServerOpts []bus.ServerOption
	startedAt     time.Time

	mu         sync.RWMutex
	closed     bool
	sessions   map[string]*session
	unsubs     []func()
	closeUnsub func()
	metrics    workerMetrics
	metricReg  metric.Registration
}

var _ io.Closer = (*Service)(nil)

func AttachTenant(tenantID string, b *bus.Bus, opts ...Option) (*Service, error) {
	if b == nil || tenantID == "" {
		panic("worker: AttachTenant: non-empty tenantID and non-nil bus required")
	}
	meter := otel.Meter("anyagent/worker")
	s := &Service{
		tenantID:  tenantID,
		bus:       b,
		startedAt: time.Now(),
		sessions:  make(map[string]*session),
		metrics:   newWorkerMetrics(meter),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}

	ctx := context.Background()
	unsubs := make([]func(), 0, 15)
	var subErr error
	bindOp(ctx, s, &unsubs, &subErr, "session.create", rpc.EventSessionCreate, s.onSessionCreate)
	bindOp(ctx, s, &unsubs, &subErr, "session.list", rpc.EventSessionList, s.onSessionList)
	bindOp(ctx, s, &unsubs, &subErr, "session.get", rpc.EventSessionGet, s.onSessionGet)
	bindOp(ctx, s, &unsubs, &subErr, "session.patch", rpc.EventSessionPatch, s.onSessionPatch)
	bindOp(ctx, s, &unsubs, &subErr, "session.delete", rpc.EventSessionDelete, s.onSessionDelete)
	bindOp(ctx, s, &unsubs, &subErr, "session.history", rpc.EventSessionHistory, s.onSessionHistory)
	bindOp(ctx, s, &unsubs, &subErr, "capabilities", rpc.EventCapabilities, s.onCapabilities)
	bindOp(ctx, s, &unsubs, &subErr, "routine.list", rpc.EventRoutineList, s.onRoutineList)
	bindOp(ctx, s, &unsubs, &subErr, "routine.create", rpc.EventRoutineCreate, s.onRoutineCreate)
	bindOp(ctx, s, &unsubs, &subErr, "routine.delete", rpc.EventRoutineDelete, s.onRoutineDelete)
	bindOp(ctx, s, &unsubs, &subErr, "routine.run", rpc.EventRoutineRun, s.onRoutineRun)
	bindOp(ctx, s, &unsubs, &subErr, "run.start", rpc.EventRunStart, s.onRunStart)
	bindOp(ctx, s, &unsubs, &subErr, "run.cancel", rpc.EventRunCancel, s.onRunCancel)
	bindOp(ctx, s, &unsubs, &subErr, "approval.list", rpc.EventApprovalList, s.onApprovalList)
	bindOp(ctx, s, &unsubs, &subErr, "approval.resolve", rpc.EventApprovalResolve, s.onApprovalResolve)
	if subErr != nil {
		return nil, subErr
	}

	s.mu.Lock()
	s.unsubs = unsubs
	s.metricReg = s.registerMetrics(meter)
	s.mu.Unlock()

	closeUnsub := b.OnClose(func() { _ = s.Close() })
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		closeUnsub()
	} else {
		s.closeUnsub = closeUnsub
		s.mu.Unlock()
	}
	return s, nil
}

func bindOp[T any](ctx context.Context, s *Service, unsubs *[]func(), errp *error, op string, typ bus.Type, h bus.Handler[T]) {
	if *errp != nil {
		return
	}
	u, err := subscribeOp(ctx, s, op, typ, h)
	if err != nil {
		for _, prev := range *unsubs {
			prev()
		}
		*unsubs = nil
		*errp = err
		return
	}
	*unsubs = append(*unsubs, u)
}

func subscribeOp[T any](ctx context.Context, s *Service, op string, typ bus.Type, h bus.Handler[T]) (func(), error) {
	return bus.Subscribe(ctx, s.bus, string(typ), func(ctx context.Context, e bus.Event[T]) error {
		start := time.Now()
		err := h(ctx, e)
		status := "ok"
		if err != nil {
			status = "error"
		}
		attrs := metric.WithAttributes(
			attribute.String("anyagent.tenant_id", s.tenantID),
			attribute.String("worker.op", op),
			attribute.String("status", status),
		)
		s.metrics.requests.Add(ctx, 1, attrs)
		s.metrics.duration.Record(ctx, time.Since(start).Seconds(), attrs)
		return err
	})
}

func (s *Service) registerMetrics(m metric.Meter) metric.Registration {
	up, err := m.Int64ObservableGauge("anyagent.worker.up", metric.WithDescription("Tenant worker attached and reporting (1 = up)"))
	if err != nil {
		return nil
	}
	sessionsGauge, err := m.Int64ObservableGauge("anyagent.worker.sessions", metric.WithDescription("Active sessions hosted by the tenant worker"))
	if err != nil {
		return nil
	}
	activeRunsGauge, err := m.Int64ObservableGauge("anyagent.worker.runs.active", metric.WithDescription("Currently executing runs in the tenant worker"))
	if err != nil {
		return nil
	}
	approvalsGauge, err := m.Int64ObservableGauge("anyagent.worker.approvals.pending", metric.WithDescription("Pending tool approvals in the tenant worker"))
	if err != nil {
		return nil
	}
	routinesGauge, err := m.Int64ObservableGauge("anyagent.worker.routines", metric.WithDescription("Configured routines in the tenant worker"))
	if err != nil {
		return nil
	}
	uptimeGauge, err := m.Float64ObservableGauge("anyagent.worker.uptime", metric.WithUnit("s"), metric.WithDescription("Tenant worker uptime in seconds"))
	if err != nil {
		return nil
	}
	tenantOpt := metric.WithAttributes(attribute.String("anyagent.tenant_id", s.tenantID))
	reg, err := m.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		list := s.sessionSnapshot()

		var activeRuns, pendingApprovals, routines int64
		for _, sess := range list {
			if sess.isRunning() {
				activeRuns++
			}
			pendingApprovals += int64(len(sess.loop.Executor().PendingApprovals()))
			sess.routinesMu.Lock()
			routines += int64(len(sess.routines))
			sess.routinesMu.Unlock()
		}
		o.ObserveInt64(up, 1, tenantOpt)
		o.ObserveInt64(sessionsGauge, int64(len(list)), tenantOpt)
		o.ObserveInt64(activeRunsGauge, activeRuns, tenantOpt)
		o.ObserveInt64(approvalsGauge, pendingApprovals, tenantOpt)
		o.ObserveInt64(routinesGauge, routines, tenantOpt)
		o.ObserveFloat64(uptimeGauge, time.Since(s.startedAt).Seconds(), tenantOpt)
		return nil
	}, up, sessionsGauge, activeRunsGauge, approvalsGauge, routinesGauge, uptimeGauge)
	if err != nil {
		return nil
	}
	return reg
}

func (s *Service) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	sessions := make([]*session, 0, len(s.sessions))
	for _, sess := range s.sessions {
		sessions = append(sessions, sess)
	}
	s.sessions = make(map[string]*session)
	unsubs := s.unsubs
	s.unsubs = nil
	closeUnsub := s.closeUnsub
	s.closeUnsub = nil
	reg := s.metricReg
	s.metricReg = nil
	s.mu.Unlock()

	if closeUnsub != nil {
		closeUnsub()
	}
	if reg != nil {
		_ = reg.Unregister()
	}
	for _, u := range unsubs {
		u()
	}
	for _, sess := range sessions {
		sess.stopRoutines()
		sess.cancelActive("")
		sess.loop.Close()
	}
	return nil
}

func (s *Service) isClosed() bool {
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	return closed
}

func (s *Service) sessionByID(id string) (*session, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sess, ok := s.sessions[id]
	return sess, ok
}

func (s *Service) sessionSnapshot() []*session {
	s.mu.RLock()
	list := make([]*session, 0, len(s.sessions))
	for _, sess := range s.sessions {
		list = append(list, sess)
	}
	s.mu.RUnlock()
	return list
}

func (s *Service) replyError(ctx context.Context, correlationID string, status int, msg string) error {
	return rpc.ReplyErr(ctx, s.bus, correlationID, status, msg)
}

func (s *Service) requireSession(ctx context.Context, correlationID, id string) (*session, error) {
	s.mu.RLock()
	closed := s.closed
	sess, ok := s.sessions[id]
	s.mu.RUnlock()
	if closed {
		return nil, s.replyError(ctx, correlationID, http.StatusServiceUnavailable, bus.ErrClosed.Error())
	}
	if !ok {
		return nil, s.replyError(ctx, correlationID, http.StatusNotFound, "unknown agent "+id)
	}
	return sess, nil
}
