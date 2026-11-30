package bus

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"go.uber.org/zap"

	"anyagent/pkg/bus/buspb"
	"anyagent/pkg/bus/buspb/buspbconnect"
	"anyagent/pkg/logs"
)

const defaultControlTimeout = 10 * time.Second

// ClientOption configures a remote gRPC Bus client or RemoteManager.
type ClientOption func(*clientConfig)

type clientConfig struct {
	controlTimeout time.Duration
	connectOpts    []connect.ClientOption
	httpClient     connect.HTTPClient
	onDisconnect   func(error)
}

func resolveClientConfig(opts []ClientOption) clientConfig {
	cfg := clientConfig{controlTimeout: defaultControlTimeout}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.controlTimeout <= 0 {
		cfg.controlTimeout = defaultControlTimeout
	}
	return cfg
}

// WithControlTimeout sets the deadline for subscription ACK barriers and
// remote CloseTenant RPCs (default 10s).
func WithControlTimeout(d time.Duration) ClientOption {
	return func(c *clientConfig) { c.controlTimeout = d }
}

// WithConnectOptions appends extra connect.ClientOption values (e.g. auth
// interceptors) on top of the mandatory connect.WithGRPC() wire option.
func WithConnectOptions(opts ...connect.ClientOption) ClientOption {
	return func(c *clientConfig) { c.connectOpts = append(c.connectOpts, opts...) }
}

// WithHTTPClient overrides the HTTP/2 transport client used by DialTenant and
// DialRemoteManager.
func WithHTTPClient(hc connect.HTTPClient) ClientOption {
	return func(c *clientConfig) { c.httpClient = hc }
}

// WithDisconnectHook registers a callback invoked once if the underlying
// bidirectional gRPC stream terminates unexpectedly (before Close is called).
func WithDisconnectHook(fn func(error)) ClientOption {
	return func(c *clientConfig) { c.onDisconnect = fn }
}

// dialRPC constructs a BusServiceClient speaking the standard gRPC wire
// protocol (connect.WithGRPC()) over HTTP/2 (TCP h2c/TLS or Unix domain socket).
func dialRPC(target string, cfg clientConfig) (buspbconnect.BusServiceClient, func(), error) {
	if target == "" {
		return nil, nil, errors.New("bus: empty remote target")
	}
	baseURL, dialUnix, err := parseClientTarget(target)
	if err != nil {
		return nil, nil, err
	}

	hc := cfg.httpClient
	cleanup := func() {}
	if hc == nil {
		var p http.Protocols
		p.SetHTTP2(true)
		p.SetUnencryptedHTTP2(true)
		tr := &http.Transport{Protocols: &p}
		if dialUnix != "" {
			tr.DialContext = func(ctx context.Context, _, _ string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "unix", dialUnix)
			}
		}
		hc = &http.Client{Transport: tr}
		cleanup = tr.CloseIdleConnections
	}

	copts := make([]connect.ClientOption, 0, 1+len(cfg.connectOpts))
	copts = append(copts, connect.WithGRPC())
	copts = append(copts, cfg.connectOpts...)
	return buspbconnect.NewBusServiceClient(hc, baseURL, copts...), cleanup, nil
}

func parseClientTarget(target string) (baseURL string, unixPath string, err error) {
	if sock, ok := parseUnixAddr(target); ok {
		if sock == "" {
			return "", "", errors.New("bus: empty unix socket path")
		}
		return "http://localhost", sock, nil
	}
	if strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") {
		return target, "", nil
	}
	if strings.HasPrefix(target, ":") {
		return "http://127.0.0.1" + target, "", nil
	}
	return "http://" + target, "", nil
}

// NewClientBus creates a tenant-scoped *Bus backed by an existing Connect/gRPC
// BusServiceClient. An empty tenantID panics.
func NewClientBus(rpc buspbconnect.BusServiceClient, tenantID string, opts ...ClientOption) *Bus {
	if rpc == nil {
		panic("bus: NewClientBus: nil BusServiceClient")
	}
	if tenantID == "" {
		panic("bus: NewClientBus: empty tenantID")
	}
	cfg := resolveClientConfig(opts)
	return &Bus{t: newClientTransport(rpc, tenantID, cfg.controlTimeout, cfg.onDisconnect)}
}

// DialTenant connects to a gRPC Bus Server (TCP or "unix:///path/to/bus.sock"),
// performs an eager stream handshake verifying connectivity and tenant
// authorization, and returns a ready *Bus for tenantID. Intended for per-tenant
// gVisor container runtimes.
func DialTenant(ctx context.Context, target, tenantID string, opts ...ClientOption) (*Bus, error) {
	if tenantID == "" {
		return nil, errors.New("bus: DialTenant: empty tenantID")
	}
	cfg := resolveClientConfig(opts)
	rpc, cleanup, err := dialRPC(target, cfg)
	if err != nil {
		return nil, err
	}
	ct := newClientTransport(rpc, tenantID, cfg.controlTimeout, cfg.onDisconnect)
	if err := ct.ensureStream(ctx); err != nil {
		_ = ct.close()
		cleanup()
		return nil, err
	}
	_ = ct.addCloseHook(cleanup)
	return &Bus{t: ct}, nil
}

// NewRemoteManager builds a multi-tenant *Manager backed by rpc so control-plane
// components (e.g. pkg/web, pkg/config) can operate against an external Bus Server.
func NewRemoteManager(rpc buspbconnect.BusServiceClient, opts ...ClientOption) *Manager {
	if rpc == nil {
		panic("bus: NewRemoteManager: nil BusServiceClient")
	}
	cfg := resolveClientConfig(opts)
	return newRemoteManagerWithCleanup(rpc, cfg, nil)
}

// DialRemoteManager dials target using Connect-Go with the gRPC wire protocol
// and returns a multi-tenant *Manager.
func DialRemoteManager(target string, opts ...ClientOption) (*Manager, error) {
	cfg := resolveClientConfig(opts)
	rpc, cleanup, err := dialRPC(target, cfg)
	if err != nil {
		return nil, err
	}
	return newRemoteManagerWithCleanup(rpc, cfg, func() error {
		cleanup()
		return nil
	}), nil
}

func newRemoteManagerWithCleanup(rpc buspbconnect.BusServiceClient, cfg clientConfig, closeMgr func() error) *Manager {
	return &Manager{
		buses: make(map[string]*Bus),
		newBus: func(tenantID string) *Bus {
			return &Bus{t: newClientTransport(rpc, tenantID, cfg.controlTimeout, cfg.onDisconnect)}
		},
		closeTenant: func(tenantID string) {
			ctx, cancel := context.WithTimeout(context.Background(), cfg.controlTimeout)
			defer cancel()
			req := connect.NewRequest(&buspb.CloseTenantRequest{TenantId: tenantID})
			req.Header().Set(HeaderTenantID, tenantID)
			if _, err := rpc.CloseTenant(ctx, req); err != nil {
				logs.Error("bus: remote CloseTenant failed",
					zap.String("tenant", tenantID), zap.Error(err))
			}
		},
		closeMgr: closeMgr,
	}
}

type clientTransport struct {
	rpc            buspbconnect.BusServiceClient
	tenantID       string
	controlTimeout time.Duration
	onDisconnect   func(error)

	subs subTable

	// mu serializes stream lifecycle, pattern refcounts, and outbound stream.Send
	// frames so ADD/REMOVE wire order matches patRefs state transitions.
	mu           sync.Mutex
	closed       bool
	patRefs      map[string]int
	reqSeq       atomic.Uint64
	stream       *connect.BidiStreamForClient[buspb.StreamRequest, buspb.StreamResponse]
	streamCancel context.CancelFunc

	ackMu       sync.Mutex
	pendingAcks map[uint64]chan error

	qMu      sync.Mutex
	queues   map[string]*fifo[rawEvent]
	workerWg sync.WaitGroup
	recvWg   sync.WaitGroup

	hookMu sync.Mutex
	hooks  []*closeHook
	done   chan struct{}
}

func newClientTransport(rpc buspbconnect.BusServiceClient, tenantID string, controlTimeout time.Duration, onDisconnect func(error)) *clientTransport {
	return &clientTransport{
		rpc:            rpc,
		tenantID:       tenantID,
		controlTimeout: controlTimeout,
		onDisconnect:   onDisconnect,
		patRefs:        make(map[string]int),
		pendingAcks:    make(map[uint64]chan error),
		queues:         make(map[string]*fifo[rawEvent]),
		done:           make(chan struct{}),
	}
}

func (c *clientTransport) isClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func (c *clientTransport) publish(ctx context.Context, typ Type, agentID, traceID string, payload json.RawMessage) (uint64, error) {
	if c.isClosed() {
		return 0, ErrClosed
	}
	req := connect.NewRequest(&buspb.PublishRequest{
		TenantId: c.tenantID,
		Type:     string(typ),
		AgentId:  agentID,
		TraceId:  traceID,
		Payload:  payload,
	})
	req.Header().Set(HeaderTenantID, c.tenantID)

	resp, err := c.rpc.Publish(ctx, req)
	if err != nil {
		return 0, c.mapError(ctx, err)
	}
	return resp.Msg.GetSeq(), nil
}

func (c *clientTransport) mapError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrClosed) {
		return ErrClosed
	}
	code := connect.CodeOf(err)
	if ctx != nil && ctx.Err() != nil && (code == connect.CodeCanceled || code == connect.CodeDeadlineExceeded) {
		return ctx.Err()
	}
	if code == connect.CodeFailedPrecondition && strings.Contains(err.Error(), ErrClosed.Error()) {
		return ErrClosed
	}
	if c.isClosed() && (code == connect.CodeCanceled || code == connect.CodeUnavailable) {
		return ErrClosed
	}
	return err
}

func (c *clientTransport) ensureStream(ctx context.Context) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClosed
	}
	if c.stream != nil {
		c.mu.Unlock()
		return nil
	}
	st, ackCh, reqID, err := c.startStreamLocked()
	c.mu.Unlock()
	if err != nil {
		return err
	}
	return c.waitAck(ctx, st, reqID, ackCh)
}

// startStreamLocked opens the bidirectional stream and sends an initial
// handshake frame. Caller must hold c.mu.
func (c *clientTransport) startStreamLocked() (*connect.BidiStreamForClient[buspb.StreamRequest, buspb.StreamResponse], chan error, uint64, error) {
	sctx, cancel := context.WithCancel(context.Background())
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

	c.stream = st
	c.streamCancel = cancel
	c.recvWg.Add(1)
	go c.recvLoop(st)
	return st, ackCh, reqID, nil
}

func (c *clientTransport) subscribe(pattern string, fn func(rawEvent) error) func() {
	localUnsub := c.subs.subscribe(pattern, fn)

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		localUnsub()
		return func() {}
	}

	var initAckCh chan error
	var initReqID uint64
	if c.stream == nil {
		_, ackCh, reqID, err := c.startStreamLocked()
		if err != nil {
			c.mu.Unlock()
			logs.Error("bus: remote stream open failed",
				zap.String("tenant", c.tenantID), zap.String("pattern", pattern), zap.Error(err))
			return localUnsub
		}
		initAckCh = ackCh
		initReqID = reqID
	}

	st := c.stream
	c.patRefs[pattern]++
	reqID := c.reqSeq.Add(1)
	ackCh := c.registerAck(reqID)
	sendErr := st.Send(&buspb.StreamRequest{
		TenantId: c.tenantID,
		ReqId:    reqID,
		Action:   buspb.SubAction_SUB_ACTION_ADD,
		Pattern:  pattern,
	})
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), c.controlTimeout)
	defer cancel()
	if initAckCh != nil {
		_ = c.waitAck(ctx, st, initReqID, initAckCh)
	}
	if sendErr != nil {
		c.removeAck(reqID)
		logs.Error("bus: remote subscribe send failed",
			zap.String("tenant", c.tenantID), zap.String("pattern", pattern), zap.Error(sendErr))
	} else if err := c.waitAck(ctx, st, reqID, ackCh); err != nil && !errors.Is(err, ErrClosed) {
		logs.Error("bus: remote subscribe ack failed",
			zap.String("tenant", c.tenantID), zap.String("pattern", pattern), zap.Error(err))
	}

	var once sync.Once
	return func() {
		once.Do(func() {
			localUnsub()
			c.mu.Lock()
			defer c.mu.Unlock()
			c.patRefs[pattern]--
			if c.patRefs[pattern] <= 0 {
				delete(c.patRefs, pattern)
				if !c.closed && c.stream != nil {
					_ = c.stream.Send(&buspb.StreamRequest{
						TenantId: c.tenantID,
						Action:   buspb.SubAction_SUB_ACTION_REMOVE,
						Pattern:  pattern,
					})
				}
			}
		})
	}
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

func (c *clientTransport) waitAck(ctx context.Context, st *connect.BidiStreamForClient[buspb.StreamRequest, buspb.StreamResponse], reqID uint64, ackCh <-chan error) error {
	select {
	case err := <-ackCh:
		return c.mapError(ctx, err)
	case <-ctx.Done():
		c.removeAck(reqID)
		_ = st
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
					Seq:     we.GetSeq(),
					Type:    Type(we.GetType()),
					AgentID: we.GetAgentId(),
					TraceID: we.GetTraceId(),
					Time:    time.Unix(0, we.GetTimeUnixNano()),
					Payload: append(json.RawMessage(nil), we.GetPayload()...),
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

	if exitErr == nil || errors.Is(exitErr, io.EOF) {
		exitErr = ErrClosed
	}
	c.failAllAcks(exitErr)
	if !c.isClosed() && c.onDisconnect != nil {
		go c.onDisconnect(exitErr)
	}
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
	if fn == nil {
		return func() {}
	}
	h := &closeHook{fn: fn}
	c.hookMu.Lock()
	closed := c.isClosed()
	if !closed {
		c.hooks = append(c.hooks, h)
	}
	c.hookMu.Unlock()
	if closed {
		fn()
		return func() {}
	}
	return func() {
		c.hookMu.Lock()
		defer c.hookMu.Unlock()
		for i, cur := range c.hooks {
			if cur == h {
				c.hooks = append(c.hooks[:i], c.hooks[i+1:]...)
				break
			}
		}
	}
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
	if st != nil {
		_ = st.CloseRequest()
	}
	if cancel != nil {
		cancel()
	}
	c.mu.Unlock()

	c.failAllAcks(ErrClosed)
	c.recvWg.Wait()

	c.qMu.Lock()
	for _, q := range c.queues {
		q.close()
	}
	c.qMu.Unlock()
	c.workerWg.Wait()

	close(c.done)

	c.hookMu.Lock()
	hooks := c.hooks
	c.hooks = nil
	c.hookMu.Unlock()
	for _, h := range hooks {
		h.fn()
	}
	return nil
}
