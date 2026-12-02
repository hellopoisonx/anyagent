package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"anyagent/pkg/telemetry"
)

const defaultControlTimeout = 10 * time.Second

type ClientOption func(*clientConfig)

type clientConfig struct {
	controlTimeout time.Duration
	authToken      string
	httpClient     *http.Client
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

// WithClientAuthToken attaches "Authorization: Bearer <token>" to every remote
// bus RPC (Publish, Stream, CloseTenant). Empty/whitespace tokens are ignored.
func WithClientAuthToken(token string) ClientOption {
	trimmed := strings.TrimSpace(token)
	return func(c *clientConfig) { c.authToken = trimmed }
}

func WithHTTPClient(hc *http.Client) ClientOption {
	return func(c *clientConfig) { c.httpClient = hc }
}

// WithDisconnectHook registers a callback invoked once if the underlying
// bidirectional gRPC stream terminates unexpectedly (before Close is called).
func WithDisconnectHook(fn func(error)) ClientOption {
	return func(c *clientConfig) { c.onDisconnect = fn }
}

type bearerAuthInterceptor string

func (tok bearerAuthInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	header := "Bearer " + string(tok)
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		if req.Header().Get("Authorization") == "" {
			req.Header().Set("Authorization", header)
		}
		return next(ctx, req)
	}
}

func (tok bearerAuthInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	header := "Bearer " + string(tok)
	return func(ctx context.Context, spec connect.Spec) connect.StreamingClientConn {
		conn := next(ctx, spec)
		if conn.RequestHeader().Get("Authorization") == "" {
			conn.RequestHeader().Set("Authorization", header)
		}
		return conn
	}
}

func (tok bearerAuthInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return next
}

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

	copts := []connect.ClientOption{connect.WithGRPC()}
	if cfg.authToken != "" {
		copts = append(copts, connect.WithInterceptors(bearerAuthInterceptor(cfg.authToken)))
	}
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

// DialRemoteManager returns a lazy Manager backed by a remote gRPC Bus Server.
// Individual tenant streams are opened on first Subscribe or DialTenant; no
// network I/O is performed during DialRemoteManager itself.
func DialRemoteManager(ctx context.Context, target string, opts ...ClientOption) (*Manager, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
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
	return newManager(
		func(tenantID string) *Bus {
			return &Bus{t: newClientTransport(rpc, tenantID, cfg.controlTimeout, cfg.onDisconnect)}
		},
		func(tenantID string) {
			ctx, cancel := context.WithTimeout(context.Background(), cfg.controlTimeout)
			defer cancel()
			req := connect.NewRequest(&buspb.CloseTenantRequest{TenantId: tenantID})
			req.Header().Set(HeaderTenantID, tenantID)
			if _, err := rpc.CloseTenant(ctx, req); err != nil {
				logs.Error("bus: remote CloseTenant failed",
					zap.String("tenant", tenantID), zap.Error(err))
			}
		},
		closeMgr,
	)
}

type clientTransport struct {
	rpc            buspbconnect.BusServiceClient
	tenantID       string
	controlTimeout time.Duration
	onDisconnect   func(error)
	disconnectOnce sync.Once
	baseCtx        context.Context
	baseCancel     context.CancelFunc

	metrics busMetrics
	subs    subTable

	// Lock order: sendMu -> mu. mu is never held across network Send calls.
	sendMu       sync.Mutex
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

	hooks closeHooks
	done  chan struct{}
}

func newClientTransport(rpc buspbconnect.BusServiceClient, tenantID string, controlTimeout time.Duration, onDisconnect func(error)) *clientTransport {
	m := newBusMetrics()
	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &clientTransport{
		rpc:            rpc,
		tenantID:       tenantID,
		controlTimeout: controlTimeout,
		onDisconnect:   onDisconnect,
		baseCtx:        baseCtx,
		baseCancel:     baseCancel,
		metrics:        m,
		subs:           subTable{tenantID: tenantID, metrics: m},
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

func (c *clientTransport) recordCall(ctx context.Context, typ Type, status string, duration time.Duration) {
	c.metrics.recordCall(ctx, c.tenantID, typ, status, duration)
}

func (c *clientTransport) notifyDisconnect(err error) {
	if c.onDisconnect == nil || c.isClosed() {
		return
	}
	c.disconnectOnce.Do(func() {
		go c.onDisconnect(err)
	})
}

func (c *clientTransport) publish(ctx context.Context, typ Type, agentID, correlationID string, payload json.RawMessage) (uint64, error) {
	if c.isClosed() {
		return 0, ErrClosed
	}
	req := connect.NewRequest(&buspb.PublishRequest{
		TenantId:     c.tenantID,
		Type:         string(typ),
		AgentId:      agentID,
		TraceId:      correlationID,
		Payload:      payload,
		TraceContext: telemetry.InjectMap(ctx),
	})
	req.Header().Set(HeaderTenantID, c.tenantID)
	telemetry.InjectHeaders(ctx, req.Header())

	resp, err := c.rpc.Publish(ctx, req)
	if err != nil {
		return 0, c.mapError(ctx, err)
	}
	return resp.Msg.GetSeq(), nil
}

// IsNonRetryable reports whether err is a deterministic protocol/auth failure
// that will not succeed on retry.
func IsNonRetryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrUnauthenticated) ||
		errors.Is(err, ErrPermissionDenied) ||
		errors.Is(err, ErrInvalidArgument) ||
		errors.Is(err, ErrClosed) {
		return true
	}
	switch connect.CodeOf(err) {
	case connect.CodeInvalidArgument,
		connect.CodePermissionDenied,
		connect.CodeUnauthenticated,
		connect.CodeNotFound,
		connect.CodeAlreadyExists,
		connect.CodeFailedPrecondition:
		return true
	default:
		return false
	}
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
	switch code {
	case connect.CodeUnauthenticated:
		return fmt.Errorf("%w: %w", ErrUnauthenticated, err)
	case connect.CodePermissionDenied:
		return fmt.Errorf("%w: %w", ErrPermissionDenied, err)
	case connect.CodeInvalidArgument:
		return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	case connect.CodeFailedPrecondition:
		var cerr *connect.Error
		if errors.As(err, &cerr) && cerr.Meta().Get(headerBusError) == busErrorClosed {
			return ErrClosed
		}
	}
	if c.isClosed() && (code == connect.CodeCanceled || code == connect.CodeUnavailable) {
		return ErrClosed
	}
	return err
}
