package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

func (s *Server) runAgent(c *gin.Context) {
	id, tenant, ok := s.resolveAgent(c, jsonError)
	if !ok {
		return
	}
	var body struct {
		Input string `json:"input"`
	}
	if !bindJSON(c, &body) {
		return
	}
	if body.Input == "" {
		jsonError(c, http.StatusBadRequest, "input must be non-empty")
		return
	}
	s.streamBusRun(c, tenant, id, func(tb *bus.Bus, runID string) error {
		callCtx, cancel := withDefaultTimeout(c.Request.Context(), defaultCreateTimeout)
		defer cancel()
		_, err := rpc.CallWithCorrelation[webproto.RunStartRequest, webproto.RunStartReply](
			callCtx, tb, runID, rpc.EventRunStart, webproto.RunStartRequest{
				ID:    id,
				Input: body.Input,
			},
		)
		return err
	})
}

func (s *Server) streamBusRun(c *gin.Context, tenant, id string, start func(tb *bus.Bus, runID string) error) {
	tb := s.buses.Bus(tenant)
	runID := bus.NewCorrelationID()
	done := make(chan struct{})
	frames := make(chan webproto.RunFrame, 256)
	unsub, subErr := bus.Subscribe[webproto.RunFrame](c.Request.Context(), tb, string(rpc.EventRunFrame), func(_ context.Context, e bus.Event[webproto.RunFrame]) error {
		if e.CorrelationID != runID {
			return nil
		}
		select {
		case frames <- e.Payload:
		case <-done:
		}
		return nil
	})
	if subErr != nil {
		if c.Request.Context().Err() != nil {
			return
		}
		writeStatusError(c, subErr, jsonError)
		return
	}
	defer func() {
		close(done)
		unsub()
	}()

	if err := start(tb, runID); err != nil {
		if c.Request.Context().Err() != nil {
			return
		}
		writeStatusError(c, err, jsonError)
		return
	}

	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("X-Accel-Buffering", "no")
	c.Writer.WriteHeaderNow()

	for {
		select {
		case frame := <-frames:
			if frame.Event != nil {
				raw, err := json.Marshal(frame.Event)
				if err != nil {
					logs.FromContext(c.Request.Context()).Warn("web: marshal run event failed",
						zap.String("agent", id),
						zap.String("run", runID),
						zap.Error(err),
					)
				} else {
					fmt.Fprintf(c.Writer, "data: %s\n\n", raw)
					c.Writer.Flush()
				}
			}
			if frame.EOF {
				return
			}
		case <-s.drainCh:
			cancelRunOnBus(tb, id, runID)
			return
		case <-c.Request.Context().Done():
			cancelRunOnBus(tb, id, runID)
			return
		}
	}
}

func cancelRunOnBus(tb *bus.Bus, agentID, runID string) {
	cancelCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := bus.Publish(bus.WithCorrelationID(cancelCtx, runID), tb, rpc.EventRunCancel, rpc.QueueWebControl, webproto.RunCancelRequest{
		ID:    agentID,
		RunID: runID,
	}); err != nil && !errors.Is(err, bus.ErrClosed) {
		logs.FromContext(cancelCtx).Warn("web: publish run cancel failed",
			zap.String("agent", agentID),
			zap.String("run", runID),
			zap.Error(err),
		)
	}
}

func (s *Server) listRoutines(c *gin.Context) {
	id, tenant, ok := s.resolveAgent(c, jsonError)
	if !ok {
		return
	}
	list, ok := callAgent[webproto.RoutineListRequest, []webproto.Routine](
		s, c, tenant, rpc.EventRoutineList, webproto.RoutineListRequest{ID: id}, jsonError,
	)
	if !ok {
		return
	}
	if list == nil {
		list = []webproto.Routine{}
	}
	c.JSON(http.StatusOK, list)
}

func (s *Server) createRoutine(c *gin.Context) {
	id, tenant, ok := s.resolveAgent(c, jsonError)
	if !ok {
		return
	}
	var body struct {
		Title       string `json:"title"`
		Prompt      string `json:"prompt"`
		IntervalSec int    `json:"intervalSec"`
	}
	if !bindJSON(c, &body) {
		return
	}
	created, ok := callAgent[webproto.RoutineCreateRequest, webproto.Routine](
		s, c, tenant, rpc.EventRoutineCreate, webproto.RoutineCreateRequest{
			ID:          id,
			Title:       body.Title,
			Prompt:      body.Prompt,
			IntervalSec: body.IntervalSec,
		}, jsonError,
	)
	if !ok {
		return
	}
	c.JSON(http.StatusCreated, created)
}

func (s *Server) deleteRoutine(c *gin.Context) {
	if _, _, ok := s.deleteAgentRoutine(c, jsonError); !ok {
		return
	}
	c.Status(http.StatusNoContent)
}

func (s *Server) runRoutine(c *gin.Context) {
	routineID := c.Param("routineID")
	id, tenant, ok := s.resolveAgent(c, jsonError)
	if !ok {
		return
	}
	s.streamBusRun(c, tenant, id, func(tb *bus.Bus, runID string) error {
		callCtx, cancel := withDefaultTimeout(c.Request.Context(), defaultCreateTimeout)
		defer cancel()
		_, err := rpc.CallWithCorrelation[webproto.RoutineRunRequest, webproto.RunStartReply](
			callCtx, tb, runID, rpc.EventRoutineRun, webproto.RoutineRunRequest{
				ID:        id,
				RoutineID: routineID,
			},
		)
		return err
	})
}
