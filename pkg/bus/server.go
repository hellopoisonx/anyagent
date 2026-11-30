package bus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"

	"connectrpc.com/connect"

	"anyagent/pkg/bus/buspb"
	"anyagent/pkg/bus/buspb/buspbconnect"
)

// HeaderTenantID is the optional HTTP/gRPC metadata header carrying tenant ID.
const HeaderTenantID = "X-Anyagent-Tenant"

// TenantAuthorizer validates or overrides the tenant ID for an incoming RPC.
// Returning a non-nil error aborts the RPC (typically with CodePermissionDenied
// or CodeUnauthenticated).
type TenantAuthorizer func(ctx context.Context, header http.Header, requestedTenant string) (string, error)

// ServerOption configures a gRPC Bus Server.
type ServerOption func(*Server)

// WithTenantAuthorizer installs a custom tenant isolation policy on Server.
func WithTenantAuthorizer(fn TenantAuthorizer) ServerOption {
	return func(s *Server) {
		s.auth = fn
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

// Server exposes a multi-tenant Manager over Connect-Go (gRPC protocol).
type Server struct {
	mgr  *Manager
	auth TenantAuthorizer
}

var _ buspbconnect.BusServiceHandler = (*Server)(nil)

// NewServer creates a BusService server backed by mgr.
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

// Handler returns the Connect/gRPC mount path and http.Handler for BusService.
func (s *Server) Handler(opts ...connect.HandlerOption) (string, http.Handler) {
	return buspbconnect.NewBusServiceHandler(s, opts...)
}

// HTTPServer builds an HTTP/2 (h2c + HTTP/1.1) server serving BusService for
// plaintext or TLS gRPC clients over TCP or Unix domain sockets.
func (s *Server) HTTPServer(addr string, opts ...connect.HandlerOption) *http.Server {
	mux := http.NewServeMux()
	path, h := s.Handler(opts...)
	mux.Handle(path, h)

	var p http.Protocols
	p.SetHTTP1(true)
	p.SetUnencryptedHTTP2(true)
	return &http.Server{
		Addr:      addr,
		Handler:   mux,
		Protocols: &p,
	}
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

func (s *Server) resolveTenant(ctx context.Context, header http.Header, requested string) (string, error) {
	if s.auth != nil {
		tid, err := s.auth(ctx, header, requested)
		if err != nil {
			var cerr *connect.Error
			if errors.As(err, &cerr) {
				return "", err
			}
			return "", connect.NewError(connect.CodePermissionDenied, err)
		}
		if tid == "" {
			return "", connect.NewError(connect.CodeInvalidArgument, errors.New("bus: empty resolved tenant_id"))
		}
		return tid, nil
	}
	hdr := header.Get(HeaderTenantID)
	if hdr != "" && requested != "" && hdr != requested {
		return "", connect.NewError(connect.CodePermissionDenied,
			fmt.Errorf("bus: mismatched tenant header %q vs request %q", hdr, requested))
	}
	if requested == "" {
		requested = hdr
	}
	if requested == "" {
		return "", connect.NewError(connect.CodeInvalidArgument, errors.New("bus: empty tenant_id"))
	}
	return requested, nil
}

// Publish implements buspbconnect.BusServiceHandler.
func (s *Server) Publish(ctx context.Context, req *connect.Request[buspb.PublishRequest]) (*connect.Response[buspb.PublishResponse], error) {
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

	tb := s.mgr.Bus(tenantID)
	seq, err := tb.t.publish(ctx, Type(req.Msg.GetType()), req.Msg.GetAgentId(), req.Msg.GetTraceId(), payload)
	if err != nil {
		switch {
		case errors.Is(err, ErrClosed):
			return nil, connect.NewError(connect.CodeFailedPrecondition, ErrClosed)
		case errors.Is(err, context.Canceled):
			return nil, connect.NewError(connect.CodeCanceled, err)
		case errors.Is(err, context.DeadlineExceeded):
			return nil, connect.NewError(connect.CodeDeadlineExceeded, err)
		default:
			return nil, connect.NewError(connect.CodeInternal, err)
		}
	}
	return connect.NewResponse(&buspb.PublishResponse{Seq: seq}), nil
}

// CloseTenant implements buspbconnect.BusServiceHandler.
func (s *Server) CloseTenant(ctx context.Context, req *connect.Request[buspb.CloseTenantRequest]) (*connect.Response[buspb.CloseTenantResponse], error) {
	tenantID, err := s.resolveTenant(ctx, req.Header(), req.Msg.GetTenantId())
	if err != nil {
		return nil, err
	}
	s.mgr.CloseTenant(tenantID)
	return connect.NewResponse(&buspb.CloseTenantResponse{}), nil
}

// Stream implements buspbconnect.BusServiceHandler.
func (s *Server) Stream(ctx context.Context, stream *connect.BidiStream[buspb.StreamRequest, buspb.StreamResponse]) error {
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

	unsub := tb.t.subscribe("*", func(e rawEvent) error {
		if !matchesAny(e.Type) {
			return nil
		}
		out.push(&buspb.StreamResponse{
			Frame: &buspb.StreamResponse_Event{
				Event: &buspb.WireEvent{
					Seq:          e.Seq,
					Type:         string(e.Type),
					AgentId:      e.AgentID,
					TraceId:      e.TraceID,
					TimeUnixNano: e.Time.UnixNano(),
					Payload:      e.Payload,
				},
			},
		})
		return nil
	})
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
