package worker

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"

	"anyagent/pkg/bus"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

type routineEntry struct {
	data   webproto.Routine
	stopCh chan struct{}
	once   sync.Once
}

func (r *routineEntry) stop() {
	if r.stopCh != nil {
		r.once.Do(func() { close(r.stopCh) })
	}
}

func (s *session) isClosed() bool {
	s.routinesMu.Lock()
	closed := s.closed
	s.routinesMu.Unlock()
	return closed
}

func (s *session) listRoutines() []webproto.Routine {
	s.routinesMu.Lock()
	defer s.routinesMu.Unlock()
	out := make([]webproto.Routine, 0, len(s.routines))
	for _, r := range s.routines {
		out = append(out, r.data)
	}
	return out
}

func (s *session) findRoutine(id string) (*routineEntry, bool) {
	s.routinesMu.Lock()
	defer s.routinesMu.Unlock()
	for _, r := range s.routines {
		if r.data.ID == id {
			return r, true
		}
	}
	return nil, false
}

func (s *session) recordRoutineRun(id string, err error) {
	s.routinesMu.Lock()
	defer s.routinesMu.Unlock()
	for _, r := range s.routines {
		if r.data.ID == id {
			r.data.LastRunAt = time.Now().UTC()
			if err != nil {
				r.data.LastError = err.Error()
			} else {
				r.data.LastError = ""
			}
			return
		}
	}
}

func (s *session) deleteRoutine(id string) bool {
	s.routinesMu.Lock()
	for i, r := range s.routines {
		if r.data.ID == id {
			s.routines = append(s.routines[:i], s.routines[i+1:]...)
			s.routinesMu.Unlock()
			r.stop()
			return true
		}
	}
	s.routinesMu.Unlock()
	return false
}

func (s *session) stopRoutines() {
	s.routinesMu.Lock()
	s.closed = true
	items := s.routines
	s.routines = nil
	s.routinesMu.Unlock()
	for _, r := range items {
		r.stop()
	}
}

func (s *Service) onRoutineList(ctx context.Context, e bus.Event[webproto.RoutineListRequest]) error {
	sess, err := s.requireSession(ctx, e.CorrelationID, e.Payload.ID)
	if sess == nil {
		return err
	}
	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, sess.listRoutines())
}

func (s *Service) onRoutineCreate(ctx context.Context, e bus.Event[webproto.RoutineCreateRequest]) error {
	sess, err := s.requireSession(ctx, e.CorrelationID, e.Payload.ID)
	if sess == nil {
		return err
	}
	title := strings.TrimSpace(e.Payload.Title)
	prompt := strings.TrimSpace(e.Payload.Prompt)
	if title == "" || prompt == "" {
		return s.replyError(ctx, e.CorrelationID, http.StatusBadRequest, "title and prompt are required")
	}
	if e.Payload.IntervalSec < 0 {
		return s.replyError(ctx, e.CorrelationID, http.StatusBadRequest, "intervalSec must be >= 0")
	}
	entry := &routineEntry{
		data: webproto.Routine{
			ID:          newRoutineID(),
			Title:       title,
			Prompt:      prompt,
			IntervalSec: e.Payload.IntervalSec,
			CreatedAt:   time.Now().UTC(),
		},
	}
	if entry.data.IntervalSec > 0 {
		entry.stopCh = make(chan struct{})
	}
	sess.routinesMu.Lock()
	if s.isClosed() {
		sess.routinesMu.Unlock()
		return s.replyError(ctx, e.CorrelationID, http.StatusServiceUnavailable, bus.ErrClosed.Error())
	}
	if sess.closed {
		sess.routinesMu.Unlock()
		return s.replyError(ctx, e.CorrelationID, http.StatusNotFound, "unknown agent "+e.Payload.ID)
	}
	sess.routines = append(sess.routines, entry)
	created := entry.data
	sess.routinesMu.Unlock()

	if entry.stopCh != nil {
		go s.runRoutineTicker(sess, entry)
	}
	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, created)
}

func (s *Service) onRoutineDelete(ctx context.Context, e bus.Event[webproto.RoutineDeleteRequest]) error {
	sess, err := s.requireSession(ctx, e.CorrelationID, e.Payload.ID)
	if sess == nil {
		return err
	}
	if !sess.deleteRoutine(e.Payload.RoutineID) {
		return s.replyError(ctx, e.CorrelationID, http.StatusNotFound, "unknown routine "+e.Payload.RoutineID)
	}
	return rpc.ReplyOK(ctx, s.bus, e.CorrelationID, struct{}{})
}

func (s *Service) onRoutineRun(ctx context.Context, e bus.Event[webproto.RoutineRunRequest]) error {
	sess, err := s.requireSession(ctx, e.CorrelationID, e.Payload.ID)
	if sess == nil {
		return err
	}
	entry, ok := sess.findRoutine(e.Payload.RoutineID)
	if !ok {
		return s.replyError(ctx, e.CorrelationID, http.StatusNotFound, "unknown routine "+e.Payload.RoutineID)
	}
	routineID := entry.data.ID
	return s.startStreamedRun(ctx, sess, runLaunch{
		runID: e.CorrelationID,
		input: entry.data.Prompt,
		onFinish: func(err error) {
			sess.recordRoutineRun(routineID, err)
		},
	})
}

func (s *Service) runRoutineTicker(sess *session, entry *routineEntry) {
	ticker := time.NewTicker(time.Duration(entry.data.IntervalSec) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-entry.stopCh:
			return
		case <-ticker.C:
			select {
			case sess.slot <- struct{}{}:
			default:
				continue
			}
			select {
			case <-entry.stopCh:
				<-sess.slot
				return
			default:
			}
			if sess.isClosed() {
				<-sess.slot
				return
			}
			runID := bus.NewCorrelationID()
			runCtx, cancel := context.WithCancel(bus.WithCorrelationID(context.Background(), runID))
			sess.setRun(runID, cancel)
			if sess.isClosed() {
				sess.clearRun(runID)
				cancel()
				<-sess.slot
				return
			}
			s.executeRun(runExecParams{
				sess:   sess,
				runCtx: runCtx,
				cancel: cancel,
				runID:  runID,
				input:  entry.data.Prompt,
				stream: false,
				onFinish: func(err error) {
					sess.recordRoutineRun(entry.data.ID, err)
				},
			})
		}
	}
}

func newRoutineID() string {
	return "rtn_" + bus.NewHexID(6)
}
