package bus

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"sync"
	"time"

	"connectrpc.com/connect"
	"go.uber.org/zap"

	"anyagent/pkg/bus/buspb"
	"anyagent/pkg/logs"
)

func (c *clientTransport) ensureStream(ctx context.Context) error {
	c.mu.Lock()
	closed, hasStream := c.closed, c.stream != nil
	c.mu.Unlock()
	if closed {
		return ErrClosed
	}
	if hasStream {
		return nil
	}

	c.sendMu.Lock()
	_, ackCh, reqID, err := c.openStreamSendLocked()
	c.sendMu.Unlock()
	if err != nil {
		return err
	}
	if ackCh == nil {
		return nil
	}
	return c.waitAck(ctx, reqID, ackCh)
}

// openStreamSendLocked requires c.sendMu and never holds c.mu across st.Send.
func (c *clientTransport) openStreamSendLocked() (*connect.BidiStreamForClient[buspb.StreamRequest, buspb.StreamResponse], chan error, uint64, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, nil, 0, ErrClosed
	}
	if c.stream != nil {
		st := c.stream
		c.mu.Unlock()
		return st, nil, 0, nil
	}
	c.mu.Unlock()

	sctx, cancel := context.WithCancel(c.baseCtx)
	st := c.rpc.Stream(sctx)
	st.RequestHeader().Set(HeaderTenantID, c.tenantID)

	reqID := c.reqSeq.Add(1)
	ackCh := c.registerAck(reqID)
	if err := st.Send(&buspb.StreamRequest{
		TenantId: c.tenantID,
		ReqId:    reqID,
		Action:   buspb.SubAction_SUB_ACTION_UNSPECIFIED,
	}); err != nil {
		c.removeAck(reqID)
		cancel()
		return nil, nil, 0, c.mapError(nil, err)
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.removeAck(reqID)
		_ = st.CloseRequest()
		cancel()
		return nil, nil, 0, ErrClosed
	}
	c.stream = st
	c.streamCancel = cancel
	c.recvWg.Add(1)
	go c.recvLoop(st)
	c.mu.Unlock()
	return st, ackCh, reqID, nil
}

func (c *clientTransport) rollbackSubscription(pattern string, localUnsub func(), sendRemove bool) {
	localUnsub()
	if sendRemove {
		c.sendMu.Lock()
		defer c.sendMu.Unlock()
	}
	c.mu.Lock()
	c.patRefs[pattern]--
	var st *connect.BidiStreamForClient[buspb.StreamRequest, buspb.StreamResponse]
	if c.patRefs[pattern] <= 0 {
		delete(c.patRefs, pattern)
		if sendRemove && !c.closed {
			st = c.stream
		}
	}
	c.mu.Unlock()
	if st != nil {
		_ = st.Send(&buspb.StreamRequest{
			TenantId: c.tenantID,
			Action:   buspb.SubAction_SUB_ACTION_REMOVE,
			Pattern:  pattern,
		})
	}
}

func (c *clientTransport) subscribe(ctx context.Context, pattern string, fn func(rawEvent) error) (func(), error) {
	if err := ctx.Err(); err != nil {
		return func() {}, err
	}
	waitCtx, cancel := context.WithTimeout(ctx, c.controlTimeout)
	defer cancel()

	// Complete the stream handshake before mutating local subscription state
	// so there is only one ACK and one clean rollback path.
	if err := c.ensureStream(waitCtx); err != nil {
		if !errors.Is(err, ErrClosed) && ctx.Err() == nil {
			logs.Error("bus: remote subscribe handshake failed",
				zap.String("tenant", c.tenantID), zap.String("pattern", pattern), zap.Error(err))
			c.notifyDisconnect(err)
		}
		return func() {}, err
	}

	localUnsub := c.subs.subscribe(pattern, fn)

	c.sendMu.Lock()
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.sendMu.Unlock()
		localUnsub()
		return func() {}, ErrClosed
	}
	st := c.stream
	if st == nil {
		c.mu.Unlock()
		c.sendMu.Unlock()
		localUnsub()
		err := errors.New("bus: stream disconnected before subscribe")
		if ctx.Err() == nil {
			c.notifyDisconnect(err)
		}
		return func() {}, err
	}
	c.patRefs[pattern]++
	c.mu.Unlock()

	reqID := c.reqSeq.Add(1)
	ackCh := c.registerAck(reqID)
	sendErr := st.Send(&buspb.StreamRequest{
		TenantId: c.tenantID,
		ReqId:    reqID,
		Action:   buspb.SubAction_SUB_ACTION_ADD,
		Pattern:  pattern,
	})
	c.sendMu.Unlock()

	if sendErr != nil {
		c.removeAck(reqID)
		c.rollbackSubscription(pattern, localUnsub, false)
		mapped := c.mapError(ctx, sendErr)
		if !errors.Is(mapped, ErrClosed) && ctx.Err() == nil {
			logs.Error("bus: remote subscribe send failed",
				zap.String("tenant", c.tenantID), zap.String("pattern", pattern), zap.Error(mapped))
			c.notifyDisconnect(mapped)
		}
		return func() {}, mapped
	}

	if err := c.waitAck(waitCtx, reqID, ackCh); err != nil {
		c.rollbackSubscription(pattern, localUnsub, true)
		if !errors.Is(err, ErrClosed) && ctx.Err() == nil {
			logs.Error("bus: remote subscribe ack failed",
				zap.String("tenant", c.tenantID), zap.String("pattern", pattern), zap.Error(err))
			c.notifyDisconnect(err)
		}
		return func() {}, err
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			c.rollbackSubscription(pattern, localUnsub, true)
		})
	}, nil
}

func (c *clientTransport) registerAck(reqID uint64) chan error {
	ch := make(chan error, 1)
	c.ackMu.Lock()
	c.pendingAcks[reqID] = ch
	c.ackMu.Unlock()
	return ch
}

func (c *clientTransport) removeAck(reqID uint64) {
	c.ackMu.Lock()
	delete(c.pendingAcks, reqID)
	c.ackMu.Unlock()
}

func (c *clientTransport) resolveAck(reqID uint64, err error) {
	c.ackMu.Lock()
	ch, ok := c.pendingAcks[reqID]
	delete(c.pendingAcks, reqID)
	c.ackMu.Unlock()
	if ok {
		ch <- err
	}
}

func (c *clientTransport) failAllAcks(err error) {
	c.ackMu.Lock()
	pending := c.pendingAcks
	c.pendingAcks = make(map[uint64]chan error)
	c.ackMu.Unlock()
	for _, ch := range pending {
		ch <- err
	}
}

func (c *clientTransport) waitAck(ctx context.Context, reqID uint64, ackCh <-chan error) error {
	select {
	case err := <-ackCh:
		return c.mapError(ctx, err)
	case <-ctx.Done():
		c.removeAck(reqID)
		return ctx.Err()
	}
}

func (c *clientTransport) recvLoop(st *connect.BidiStreamForClient[buspb.StreamRequest, buspb.StreamResponse]) {
	defer c.recvWg.Done()
	var exitErr error
	for {
		resp, err := st.Receive()
		if err != nil {
			exitErr = err
			break
		}
		switch f := resp.GetFrame().(type) {
		case *buspb.StreamResponse_AckReqId:
			c.resolveAck(f.AckReqId, nil)
		case *buspb.StreamResponse_Event:
			if we := f.Event; we != nil {
				c.enqueueEvent(rawEvent{
					Seq:           we.GetSeq(),
					Type:          Type(we.GetType()),
					AgentID:       we.GetAgentId(),
					CorrelationID: we.GetTraceId(),
					TraceContext:  maps.Clone(we.GetTraceContext()),
					Time:          time.Unix(0, we.GetTimeUnixNano()),
					Payload:       append(json.RawMessage(nil), we.GetPayload()...),
				})
			}
		case *buspb.StreamResponse_BusClosed:
			if f.BusClosed {
				c.failAllAcks(ErrClosed)
				go func() { _ = c.close() }()
				return
			}
		}
	}

	c.mu.Lock()
	if c.stream == st {
		c.stream = nil
		if c.streamCancel != nil {
			c.streamCancel()
			c.streamCancel = nil
		}
	}
	c.mu.Unlock()

	if errors.Is(exitErr, io.EOF) {
		exitErr = ErrClosed
	}
	c.failAllAcks(exitErr)
	c.notifyDisconnect(exitErr)
}

func (c *clientTransport) enqueueEvent(e rawEvent) {
	c.qMu.Lock()
	q, ok := c.queues[e.AgentID]
	if !ok {
		q = newFIFO[rawEvent]()
		c.queues[e.AgentID] = q
		c.workerWg.Add(1)
		go c.agentWorker(q)
	}
	q.push(e)
	c.qMu.Unlock()
}

func (c *clientTransport) agentWorker(q *fifo[rawEvent]) {
	defer c.workerWg.Done()
	for {
		e, ok := q.pop()
		if !ok {
			return
		}
		c.subs.dispatch(e)
	}
}

func (c *clientTransport) addCloseHook(fn func()) func() {
	return c.hooks.add(fn)
}

func (c *clientTransport) close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		<-c.done
		return nil
	}
	c.closed = true
	st := c.stream
	cancel := c.streamCancel
	c.stream = nil
	c.streamCancel = nil
	c.mu.Unlock()

	c.baseCancel()
	if cancel != nil {
		cancel()
	}
	if st != nil {
		c.sendMu.Lock()
		_ = st.CloseRequest()
		c.sendMu.Unlock()
	}

	c.failAllAcks(ErrClosed)
	c.recvWg.Wait()

	c.qMu.Lock()
	for _, q := range c.queues {
		q.close()
	}
	c.qMu.Unlock()
	c.workerWg.Wait()

	hooks := c.hooks.close()
	close(c.done)
	for _, h := range hooks {
		h.fn()
	}
	return nil
}
