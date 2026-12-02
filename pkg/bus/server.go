package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"go.uber.org/zap"

	"anyagent/pkg/authutil"
	"anyagent/pkg/bus/buspb"
	"anyagent/pkg/bus/buspb/buspbconnect"
	"anyagent/pkg/logs"
	"anyagent/pkg/telemetry"
)

// HeaderTenantID is the optional HTTP/gRPC metadata header carrying tenant ID.
const HeaderTenantID = "X-Anyagent-Tenant"

const (
	headerBusError = "X-Anyagent-Bus-Error"
	busErrorClosed = "closed"
)

// TenantAuthorizer validates or overrides the tenant ID for an incoming RPC.
// Returning a non-nil error aborts the RPC (typically with CodePermissionDenied
// or CodeUnauthenticated).
type TenantAuthorizer func(ctx context.Context, header http.Header, requestedTenant string) (string, error)

type ServerOption func(*Server)

func WithTenantAuthorizer(fn TenantAuthorizer) ServerOption {
	return func(s *Server) {
		if fn != nil {
			s.auths = append(s.auths, fn)
		}
	}
}

// WithServerAuthToken enforces "Authorization: Bearer <token>" on all bus RPCs.
// An empty/whitespace token leaves bearer authentication disabled.
func WithServerAuthToken(token string) ServerOption {
	trimmed := strings.TrimSpace(token)
	return func(s *Server) {
		s.authToken = trimmed
	}
}

// WithDisableCloseTenant rejects remote CloseTenant RPCs with ErrPermissionDenied.
func WithDisableCloseTenant() ServerOption {
	return func(s *Server) {
		s.disableCloseTenant = true
	}
}

// WithRequireTenantHeader requires a non-empty X-Anyagent-Tenant header on all
// RPCs and rejects missing or mismatched headers with ErrPermissionDenied.
func WithRequireTenantHeader() ServerOption {
	return func(s *Server) {
		s.requireTenantHeader = true
	}
}

// WithPinnedTenant hard-pins all RPCs on this Server to tenantID, rejecting any
// cross-tenant request with PermissionDenied. Intended for mounting a dedicated
// Unix domain socket into one tenant's gVisor sandbox so untrusted container
// processes cannot spoof another tenant's ID.
func WithPinnedTenant(tenantID string) ServerOption {
	if tenantID == "" {
		panic("bus: WithPinnedTenant: empty tenantID")
	}
	return WithTenantAuthorizer(func(_ context.Context, header http.Header, requested string) (string, error) {
		if hdr := header.Get(HeaderTenantID); hdr != "" && hdr != tenantID {
			return "", connect.NewError(connect.CodePermissionDenied,
				fmt.Errorf("bus: header tenant %q forbidden on socket pinned to %q", hdr, tenantID))
		}
		if requested != "" && requested != tenantID {
			return "", connect.NewError(connect.CodePermissionDenied,
				fmt.Errorf("bus: tenant %q forbidden on socket pinned to %q", requested, tenantID))
		}
		return tenantID, nil
	})
}

// WithLatchingTenant permanently latches the Server to the first tenant that
// makes an RPC, rejecting any subsequent cross-tenant RPC with PermissionDenied.
// When onClaim is non-nil, it is called once after the tenant latches.
func WithLatchingTenant(onClaim func(tenantID string)) ServerOption {
	var (
		mu          sync.Mutex
		boundTenant string
	)
	return WithTenantAuthorizer(func(_ context.Context, header http.Header, requested string) (string, error) {
		tid, err := resolveHeaderTenant(header, requested, false)
		if err != nil {
			return "", err
		}
		mu.Lock()
		if boundTenant == "" {
			boundTenant = tid
			mu.Unlock()
			if onClaim != nil {
				onClaim(tid)
			}
			return tid, nil
		}
		bound := boundTenant
		mu.Unlock()
		if tid != bound {
			return "", connect.NewError(connect.CodePermissionDenied,
				fmt.Errorf("bus: tenant %q forbidden on warm worker bound to %q", tid, bound))
		}
		return tid, nil
	})
}

type Server struct {
	mgr                 *Manager
	auths               []TenantAuthorizer
	authToken           string
	disableCloseTenant  bool
	requireTenantHeader bool
}

type rpcHandler struct {
	s *Server
}

var _ buspbconnect.BusServiceHandler = (*rpcHandler)(nil)

func NewServer(mgr *Manager, opts ...ServerOption) *Server {
	if mgr == nil {
		panic("bus: NewServer: nil Manager")
	}
	s := &Server{mgr: mgr}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// NewHTTPHandler builds an http.Handler serving the BusService gRPC/Connect API.
func NewHTTPHandler(mgr *Manager, opts ...ServerOption) http.Handler {
	mux := http.NewServeMux()
	path, h := NewServer(mgr, opts...).Handler()
	mux.Handle(path, h)
	return mux
}

func (s *Server) Handler() (string, http.Handler) {
	return buspbconnect.NewBusServiceHandler(&rpcHandler{s: s})
}

// NewH2CServer builds an HTTP/1.1 + HTTP/2 (h2c) server for plaintext
// Connect/gRPC services over TCP or Unix domain sockets.
func NewH2CServer(addr string, handler http.Handler) *http.Server {
	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		Protocols:         &p,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
}

// HTTPServer builds an HTTP/2 (h2c + HTTP/1.1) server serving BusService for
// plaintext or TLS gRPC clients over TCP or Unix domain sockets.
func (s *Server) HTTPServer(addr string) *http.Server {
	mux := http.NewServeMux()
	path, h := s.Handler()
	mux.Handle(path, h)
	return NewH2CServer(addr, mux)
}

// Listen opens a TCP listener or Unix domain socket ("unix:///path/to/bus.sock"
// or "unix:/path/to/bus.sock"), removing a stale socket file if present.
func Listen(addr string) (net.Listener, error) {
	if sockPath, ok := parseUnixAddr(addr); ok {
		if sockPath == "" {
			return nil, errors.New("bus: empty unix socket path")
		}
		if fi, err := os.Lstat(sockPath); err == nil {
			if fi.Mode()&os.ModeSocket == 0 {
				return nil, fmt.Errorf("bus: path %q exists and is not a socket", sockPath)
			}
			if err := os.Remove(sockPath); err != nil {
				return nil, fmt.Errorf("bus: remove stale socket %q: %w", sockPath, err)
			}
		}
		return net.Listen("unix", sockPath)
	}
	return net.Listen("tcp", addr)
}

func parseUnixAddr(addr string) (string, bool) {
	if strings.HasPrefix(addr, "unix://") {
		return strings.TrimPrefix(addr, "unix://"), true
	}
	if strings.HasPrefix(addr, "unix:") {
		return strings.TrimPrefix(addr, "unix:"), true
	}
	return "", false
}

func (s *Server) checkAuthToken(header http.Header) error {
	if s.authToken == "" {
		return nil
	}
	got, err := authutil.ParseBearer(header.Get("Authorization"))
	if err != nil || !authutil.ConstantTimeEqual(got, s.authToken) {
		logs.Warn("bus: auth token rejected",
			zap.String("tenant_header", strings.TrimSpace(header.Get(HeaderTenantID))),
			zap.Bool("header_present", header.Get("Authorization") != ""))
		return connect.NewError(connect.CodeUnauthenticated, ErrUnauthenticated)
	}
	return nil
}

func (s *Server) resolveTenant(ctx context.Context, header http.Header, requested string) (string, error) {
	if err := s.checkAuthToken(header); err != nil {
		return "", err
	}
	if s.requireTenantHeader {
		var err error
		requested, err = resolveHeaderTenant(header, requested, true)
		if err != nil {
			logs.Warn("bus: tenant header rejected", zap.String("requested", requested), zap.Error(err))
			return "", err
		}
	}
	if len(s.auths) > 0 {
		cur := requested
		for _, auth := range s.auths {
			tid, err := auth(ctx, header, cur)
			if err != nil {
				logs.Warn("bus: tenant authorizer rejected",
					zap.String("requested", cur),
					zap.String("tenant_header", strings.TrimSpace(header.Get(HeaderTenantID))),
					zap.Error(err))
				var cerr *connect.Error
				if errors.As(err, &cerr) {
					return "", err
				}
				switch {
				case errors.Is(err, ErrUnauthenticated):
					return "", connect.NewError(connect.CodeUnauthenticated, err)
				case errors.Is(err, ErrInvalidArgument):
					return "", connect.NewError(connect.CodeInvalidArgument, err)
				default:
					return "", connect.NewError(connect.CodePermissionDenied, err)
				}
			}
			if err := ValidateTenantID(tid); err != nil {
				return "", connect.NewError(connect.CodeInvalidArgument, err)
			}
			cur = tid
		}
		return cur, nil
	}
	tid, err := resolveHeaderTenant(header, requested, false)
	if err != nil {
		logs.Warn("bus: tenant resolution rejected", zap.String("requested", requested), zap.Error(err))
		return "", err
	}
	return tid, nil
}

func resolveHeaderTenant(header http.Header, requested string, requireHeader bool) (string, error) {
	hdr := strings.TrimSpace(header.Get(HeaderTenantID))
	if requireHeader && hdr == "" {
		return "", connect.NewError(connect.CodePermissionDenied, errors.New("bus: X-Anyagent-Tenant header is required"))
	}
	if hdr != "" && requested != "" && hdr != requested {
		return "", connect.NewError(connect.CodePermissionDenied,
			fmt.Errorf("bus: mismatched tenant header %q vs request %q", hdr, requested))
	}
	if requested == "" {
		requested = hdr
	}
	if err := ValidateTenantID(requested); err != nil {
		return "", connect.NewError(connect.CodeInvalidArgument, err)
	}
	return requested, nil
}

func connectBusErr(err error) error {
	switch {
	case errors.Is(err, ErrClosed):
		cerr := connect.NewError(connect.CodeFailedPrecondition, ErrClosed)
		cerr.Meta().Set(headerBusError, busErrorClosed)
		return cerr
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err)
	default:
		return connect.NewError(connect.CodeInternal, err)
	}
}

func (h *rpcHandler) Publish(ctx context.Context, req *connect.Request[buspb.PublishRequest]) (*connect.Response[buspb.PublishResponse], error) {
	s := h.s
	tenantID, err := s.resolveTenant(ctx, req.Header(), req.Msg.GetTenantId())
	if err != nil {
		return nil, err
	}
	payload := json.RawMessage(req.Msg.GetPayload())
	if len(payload) == 0 {
		payload = json.RawMessage("null")
	} else if !json.Valid(payload) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("bus: invalid JSON payload"))
	}

	ctx = telemetry.ExtractHeaders(ctx, req.Header())
	if tc := req.Msg.GetTraceContext(); len(tc) > 0 {
		ctx = telemetry.ExtractMap(ctx, tc)
	}
	tb := s.mgr.Bus(tenantID)
	seq, err := tb.t.publish(ctx, Type(req.Msg.GetType()), req.Msg.GetAgentId(), req.Msg.GetTraceId(), payload)
	if err != nil {
		return nil, connectBusErr(err)
	}
	return connect.NewResponse(&buspb.PublishResponse{Seq: seq}), nil
}

func (h *rpcHandler) CloseTenant(ctx context.Context, req *connect.Request[buspb.CloseTenantRequest]) (*connect.Response[buspb.CloseTenantResponse], error) {
	s := h.s
	if err := s.checkAuthToken(req.Header()); err != nil {
		return nil, err
	}
	if s.disableCloseTenant {
		return nil, connect.NewError(connect.CodePermissionDenied, ErrPermissionDenied)
	}
	tenantID, err := s.resolveTenant(ctx, req.Header(), req.Msg.GetTenantId())
	if err != nil {
		return nil, err
	}
	s.mgr.CloseTenant(tenantID)
	return connect.NewResponse(&buspb.CloseTenantResponse{}), nil
}

func (h *rpcHandler) Stream(ctx context.Context, stream *connect.BidiStream[buspb.StreamRequest, buspb.StreamResponse]) error {
	s := h.s
	if err := s.checkAuthToken(stream.RequestHeader()); err != nil {
		return err
	}
	firstReq, err := stream.Receive()
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return err
	}
	tenantID, err := s.resolveTenant(ctx, stream.RequestHeader(), firstReq.GetTenantId())
	if err != nil {
		return err
	}

	tb := s.mgr.Bus(tenantID)
	out := newFIFO[*buspb.StreamResponse]()

	var patMu sync.RWMutex
	patterns := make(map[string]struct{})
	matchesAny := func(typ Type) bool {
		patMu.RLock()
		defer patMu.RUnlock()
		for p := range patterns {
			if match(p, typ) {
				return true
			}
		}
		return false
	}

	var sendWg sync.WaitGroup
	sendWg.Add(1)
	go func() {
		defer sendWg.Done()
		for {
			msg, ok := out.pop()
			if !ok {
				return
			}
			if err := stream.Send(msg); err != nil {
				return
			}
			if msg.GetBusClosed() {
				return
			}
		}
	}()
	defer func() {
		out.close()
		sendWg.Wait()
	}()

	unsub, err := tb.t.subscribe(ctx, "*", func(e rawEvent) error {
		if !matchesAny(e.Type) {
			return nil
		}
		out.push(&buspb.StreamResponse{
			Frame: &buspb.StreamResponse_Event{
				Event: &buspb.WireEvent{
					Seq:          e.Seq,
					Type:         string(e.Type),
					AgentId:      e.AgentID,
					TraceId:      e.CorrelationID,
					TimeUnixNano: e.Time.UnixNano(),
					Payload:      e.Payload,
					TraceContext: maps.Clone(e.TraceContext),
				},
			},
		})
		return nil
	})
	if err != nil {
		return connectBusErr(err)
	}
	defer unsub()

	unhook := tb.t.addCloseHook(func() {
		out.push(&buspb.StreamResponse{
			Frame: &buspb.StreamResponse_BusClosed{BusClosed: true},
		})
		out.close()
	})
	defer unhook()

	applyReq := func(req *buspb.StreamRequest) error {
		if reqTenant := req.GetTenantId(); reqTenant != "" && reqTenant != tenantID {
			return connect.NewError(connect.CodePermissionDenied,
				fmt.Errorf("bus: stream tenant %q cannot switch to %q", tenantID, reqTenant))
		}
		switch req.GetAction() {
		case buspb.SubAction_SUB_ACTION_UNSPECIFIED:
		case buspb.SubAction_SUB_ACTION_ADD:
			patMu.Lock()
			patterns[req.GetPattern()] = struct{}{}
			patMu.Unlock()
		case buspb.SubAction_SUB_ACTION_REMOVE:
			patMu.Lock()
			delete(patterns, req.GetPattern())
			patMu.Unlock()
		}
		if req.GetReqId() != 0 {
			out.push(&buspb.StreamResponse{
				Frame: &buspb.StreamResponse_AckReqId{AckReqId: req.GetReqId()},
			})
		}
		return nil
	}

	if err := applyReq(firstReq); err != nil {
		return err
	}
	for {
		req, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if err := applyReq(req); err != nil {
			return err
		}
	}
}
