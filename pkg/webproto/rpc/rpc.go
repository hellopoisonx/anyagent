// Package rpc implements the typed request/reply RPC protocol carried over
// pkg/bus between pkg/web (control plane) and pkg/worker (tenant runtime).
package rpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"anyagent/pkg/bus"
)

// Dedicated per-tenant bus queue keys so web control/reply traffic never
// blocks or interleaves with an agent's ctxmgr/loop FIFO queue.
const (
	QueueWebControl = "_web.ctl"
	QueueWebReply   = "_web.reply"
)

// DefaultCallTimeout bounds request/reply bus RPCs when the caller supplies no deadline.
const DefaultCallTimeout = 15 * time.Second

// StatusClientClosedRequest is the standard HTTP status code returned when a
// caller cancels a request before the worker replies.
const StatusClientClosedRequest = 499

func StreamQueue(sessionID string) string {
	return "_web.stream." + sessionID
}

const (
	EventSessionCreate   bus.Type = "web.session.create"
	EventSessionList     bus.Type = "web.session.list"
	EventSessionGet      bus.Type = "web.session.get"
	EventSessionPatch    bus.Type = "web.session.patch"
	EventSessionDelete   bus.Type = "web.session.delete"
	EventSessionHistory  bus.Type = "web.session.history"
	EventCapabilities    bus.Type = "web.session.capabilities"
	EventRoutineList     bus.Type = "web.session.routine.list"
	EventRoutineCreate   bus.Type = "web.session.routine.create"
	EventRoutineDelete   bus.Type = "web.session.routine.delete"
	EventRoutineRun      bus.Type = "web.session.routine.run"
	EventRunStart        bus.Type = "web.run.start"
	EventRunFrame        bus.Type = "web.run.frame"
	EventRunCancel       bus.Type = "web.run.cancel"
	EventApprovalList    bus.Type = "web.approval.list"
	EventApprovalResolve bus.Type = "web.approval.resolve"
	EventReply           bus.Type = "web.reply"
)

// WebOutboundPatterns returns the bus subscription patterns forwarded from the
// control plane to a tenant worker sandbox.
func WebOutboundPatterns() []string {
	return []string{
		"web.session.*",
		string(EventRunStart),
		string(EventRunCancel),
		"web.approval.*",
	}
}

// WebInboundPatterns returns the bus subscription patterns forwarded from a
// tenant worker sandbox back to the control plane.
func WebInboundPatterns() []string {
	return []string{
		string(EventReply),
		string(EventRunFrame),
	}
}

type ReplyEnvelope struct {
	Status int             `json:"status"`
	Error  string          `json:"error,omitempty"`
	Data   json.RawMessage `json:"data,omitempty"`
}

// StatusError carries an HTTP-style status code and message returned over the
// web-to-worker RPC boundary.
type StatusError struct {
	Status  int
	Message string
}

func (e *StatusError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if text := http.StatusText(e.Status); text != "" {
		return text
	}
	return fmt.Sprintf("status %d", e.Status)
}

// StatusCode maps an RPC error to an HTTP status code and message.
func StatusCode(err error) (int, string) {
	if err == nil {
		return http.StatusOK, ""
	}
	var se *StatusError
	if errors.As(err, &se) {
		status := se.Status
		if status <= 0 {
			status = http.StatusInternalServerError
		}
		return status, se.Error()
	}
	switch {
	case errors.Is(err, bus.ErrInvalidArgument):
		return http.StatusBadRequest, err.Error()
	case errors.Is(err, bus.ErrUnauthenticated):
		return http.StatusUnauthorized, err.Error()
	case errors.Is(err, bus.ErrPermissionDenied):
		return http.StatusForbidden, err.Error()
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout, err.Error()
	case errors.Is(err, context.Canceled):
		return StatusClientClosedRequest, err.Error()
	default:
		return http.StatusServiceUnavailable, err.Error()
	}
}

// CallWithCorrelation publishes req on QueueWebControl correlated by
// correlationID and awaits the matching ReplyEnvelope on QueueWebReply. Any
// non-2xx reply or non-empty reply error is returned as *StatusError.
func CallWithCorrelation[Req, Resp any](ctx context.Context, b *bus.Bus, correlationID string, typ bus.Type, req Req) (Resp, error) {
	var zero Resp
	if ctx == nil {
		ctx = context.Background()
	}
	start := time.Now()
	callCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultCallTimeout)
		defer cancel()
	}
	metricStatus := "ok"
	defer func() {
		b.RecordCall(callCtx, typ, metricStatus, time.Since(start))
	}()
	if correlationID == "" {
		correlationID = bus.NewCorrelationID()
	}
	ch := make(chan ReplyEnvelope, 1)
	unsub, subErr := bus.Subscribe[ReplyEnvelope](ctx, b, string(EventReply), func(_ context.Context, e bus.Event[ReplyEnvelope]) error {
		if e.CorrelationID == correlationID {
			select {
			case ch <- e.Payload:
			default:
			}
		}
		return nil
	})
	if subErr != nil {
		metricStatus = "error"
		return zero, subErr
	}
	defer unsub()

	if _, pubErr := bus.Publish(bus.WithCorrelationID(ctx, correlationID), b, typ, QueueWebControl, req); pubErr != nil {
		metricStatus = "error"
		return zero, pubErr
	}

	select {
	case env := <-ch:
		if env.Error != "" || env.Status < http.StatusOK || env.Status >= http.StatusMultipleChoices {
			metricStatus = "error"
			status := env.Status
			if status < http.StatusBadRequest {
				status = http.StatusInternalServerError
			}
			msg := env.Error
			if msg == "" {
				msg = http.StatusText(status)
			}
			return zero, &StatusError{Status: status, Message: msg}
		}
		if len(env.Data) == 0 {
			return zero, nil
		}
		var out Resp
		if decErr := json.Unmarshal(env.Data, &out); decErr != nil {
			metricStatus = "error"
			return zero, &StatusError{
				Status:  http.StatusInternalServerError,
				Message: fmt.Sprintf("webproto/rpc: decode %s reply: %v", typ, decErr),
			}
		}
		return out, nil
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			metricStatus = "timeout"
		} else {
			metricStatus = "canceled"
		}
		return zero, ctx.Err()
	}
}

func Call[Req, Resp any](ctx context.Context, b *bus.Bus, typ bus.Type, req Req) (Resp, error) {
	return CallWithCorrelation[Req, Resp](ctx, b, bus.NewCorrelationID(), typ, req)
}

// ReplyOK publishes a 200 OK ReplyEnvelope carrying payload onto QueueWebReply.
func ReplyOK[T any](ctx context.Context, b *bus.Bus, correlationID string, payload T) error {
	if ctx == nil {
		ctx = context.Background()
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	_, err = bus.Publish(bus.WithCorrelationID(ctx, correlationID), b, EventReply, QueueWebReply, ReplyEnvelope{
		Status: http.StatusOK,
		Data:   raw,
	})
	return err
}

// ReplyErr publishes a non-2xx ReplyEnvelope onto QueueWebReply. Status codes
// below 400 default to 500 Internal Server Error, and empty messages fall back
// to http.StatusText(status).
func ReplyErr(ctx context.Context, b *bus.Bus, correlationID string, status int, errMsg string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if status < http.StatusBadRequest {
		status = http.StatusInternalServerError
	}
	if errMsg == "" {
		errMsg = http.StatusText(status)
	}
	_, err := bus.Publish(bus.WithCorrelationID(ctx, correlationID), b, EventReply, QueueWebReply, ReplyEnvelope{
		Status: status,
		Error:  errMsg,
	})
	return err
}
