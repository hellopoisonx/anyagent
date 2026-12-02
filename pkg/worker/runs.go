package worker

import (
	"context"
	"errors"
	"net/http"

	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/loop"
	"anyagent/pkg/tools"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func (s *session) setRun(runID string, cancel context.CancelFunc) {
	s.runMu.Lock()
	s.activeRunID = runID
	s.cancelRun = cancel
	s.runMu.Unlock()
}

func (s *session) clearRun(runID string) {
	s.runMu.Lock()
	if s.activeRunID == runID {
		s.activeRunID = ""
		s.cancelRun = nil
	}
	s.runMu.Unlock()
}

func (s *session) isRunning() bool {
	s.runMu.Lock()
	active := s.activeRunID != ""
	s.runMu.Unlock()
	return active
}

func (s *session) cancelActive(runID string) {
	s.runMu.Lock()
	var fn context.CancelFunc
	if runID == "" || s.activeRunID == runID {
		fn = s.cancelRun
	}
	s.runMu.Unlock()
	if fn != nil {
		fn()
	}
}

type runLaunch struct {
	runID    string
	input    string
	onFinish func(error)
}

type runExecParams struct {
	sess     *session
	runCtx   context.Context
	cancel   context.CancelFunc
	runID    string
	input    string
	stream   bool
	onFinish func(error)
}

func (s *Service) onRunStart(ctx context.Context, e bus.Event[webproto.RunStartRequest]) error {
	sess, err := s.requireSession(ctx, e.CorrelationID, e.Payload.ID)
	if sess == nil {
		return err
	}
	if e.Payload.Input == "" {
		return s.replyError(ctx, e.CorrelationID, http.StatusBadRequest, "input must be non-empty")
	}
	return s.startStreamedRun(ctx, sess, runLaunch{
		runID: e.CorrelationID,
		input: e.Payload.Input,
	})
}

func (s *Service) startStreamedRun(ctx context.Context, sess *session, launch runLaunch) error {
	select {
	case sess.slot <- struct{}{}:
	default:
		return s.replyError(ctx, launch.runID, http.StatusConflict, "agent is running a cycle")
	}

	baseCtx := ctx
	runCtx, cancel := context.WithCancel(bus.WithCorrelationID(baseCtx, launch.runID))
	sess.setRun(launch.runID, cancel)

	if s.isClosed() {
		sess.clearRun(launch.runID)
		cancel()
		<-sess.slot
		return s.replyError(ctx, launch.runID, http.StatusServiceUnavailable, bus.ErrClosed.Error())
	}
	if sess.isClosed() {
		sess.clearRun(launch.runID)
		cancel()
		<-sess.slot
		return s.replyError(ctx, launch.runID, http.StatusNotFound, "unknown agent "+sess.loop.ID())
	}

	if err := rpc.ReplyOK(baseCtx, s.bus, launch.runID, webproto.RunStartReply{RunID: launch.runID}); err != nil {
		sess.clearRun(launch.runID)
		cancel()
		<-sess.slot
		return err
	}

	go s.executeRun(runExecParams{
		sess:     sess,
		runCtx:   runCtx,
		cancel:   cancel,
		runID:    launch.runID,
		input:    launch.input,
		stream:   true,
		onFinish: launch.onFinish,
	})
	return nil
}

func (s *Service) executeRun(p runExecParams) {
	var runErr error
	defer func() {
		p.cancel()
		p.sess.clearRun(p.runID)
		<-p.sess.slot
		if p.onFinish != nil {
			p.onFinish(runErr)
		}
	}()

	queue := rpc.StreamQueue(p.sess.loop.ID())
	frameCtx := bus.WithCorrelationID(context.WithoutCancel(p.runCtx), p.runID)
	publishFrame := func(kind string, frame webproto.RunFrame) {
		if _, err := bus.Publish(frameCtx, s.bus, rpc.EventRunFrame, queue, frame); err != nil && !errors.Is(err, bus.ErrClosed) {
			logs.FromContext(frameCtx).Warn("worker: publish run frame failed",
				zap.String("tenant", s.tenantID),
				zap.String("agent", p.sess.loop.ID()),
				zap.String("runID", p.runID),
				zap.String("frame", kind),
				zap.Error(err),
			)
		}
	}

	var emit func(loop.Event)
	if p.stream {
		emit = func(ev loop.Event) {
			publishFrame(string(ev.Type), webproto.RunFrame{
				Event: &webproto.RunEvent{
					Type:       webproto.EventKind(ev.Type),
					Turn:       ev.Turn,
					Delta:      ev.Delta,
					CallID:     ev.CallID,
					Name:       ev.Name,
					Arguments:  ev.Arguments,
					Permission: webproto.Permission(ev.Permission),
					Approved:   ev.Approved,
					Remember:   ev.Remember,
					Output:     ev.Output,
				},
			})
		}
	}

	if err := p.sess.loop.Run(p.runCtx, p.input, emit); err != nil {
		runErr = err
		if p.stream {
			publishFrame(string(webproto.KindError), webproto.RunFrame{
				Event: &webproto.RunEvent{Type: webproto.KindError, Output: err.Error()},
			})
		}
	}
	if p.stream {
		publishFrame("eof", webproto.RunFrame{EOF: true})
	}
}

func (s *Service) onRunCancel(_ context.Context, e bus.Event[webproto.RunCancelRequest]) error {
	if sess, ok := s.sessionByID(e.Payload.ID); ok {
		sess.cancelActive(e.Payload.RunID)
	}
	return nil
}

func (s *Service) onApprovalList(ctx context.Context, e bus.Event[webproto.ApprovalListRequest]) error {
	sess, err := s.requireSession(ctx, e.CorrelationID, e.Payload.ID)
	if sess == nil {
		return err
	}
	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, toProtoApprovals(sess.loop.Executor().PendingApprovals()))
}

func (s *Service) onApprovalResolve(ctx context.Context, e bus.Event[webproto.ApprovalResolveRequest]) error {
	sess, err := s.requireSession(ctx, e.CorrelationID, e.Payload.ID)
	if sess == nil {
		return err
	}
	if e.Payload.Approved == nil {
		return s.replyError(ctx, e.CorrelationID, http.StatusBadRequest, "approved is required")
	}
	res, err := sess.loop.Executor().ResolveApproval(e.Payload.CallID, tools.ApprovalDecision{
		Approved: *e.Payload.Approved,
		Remember: e.Payload.Remember,
		Reason:   e.Payload.Reason,
	})
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, tools.ErrApprovalNotFound) {
			status = http.StatusNotFound
		}
		return s.replyError(ctx, e.CorrelationID, status, err.Error())
	}
	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, webproto.ApprovalResolution(res))
}
