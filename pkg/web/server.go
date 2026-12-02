package web

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/time/rate"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/webproto"
	"anyagent/pkg/webproto/rpc"
)

const (
	defaultCreateTimeout      = 60 * time.Second
	defaultTenantProbeTimeout = 3 * time.Second
)

type Option func(*Server)

func WithReadinessCheck(fn func(context.Context) error) Option {
	return func(s *Server) {
		s.readyCheck = fn
	}
}

type Server struct {
	buses  *bus.Manager
	engine *gin.Engine

	routesOnce sync.Once

	auth                Authenticator
	allowInsecureNoAuth bool

	maxBodyBytes int64
	rateRPS      float64
	rateBurst    int
	limMu        sync.Mutex
	limiters     map[string]*rate.Limiter

	readyCheck func(context.Context) error
	draining   atomic.Bool
	drainOnce  sync.Once
	drainCh    chan struct{}

	metrics webMetrics

	mu           sync.RWMutex
	agentTenants map[string]string
}

var _ io.Closer = (*Server)(nil)

func New(buses *bus.Manager, opts ...Option) *Server {
	s := &Server{
		buses:        buses,
		engine:       gin.New(),
		maxBodyBytes: defaultMaxBodyBytes,
		limiters:     make(map[string]*rate.Limiter),
		drainCh:      make(chan struct{}),
		agentTenants: make(map[string]string),
		metrics:      newWebMetrics(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.auth == nil && s.allowInsecureNoAuth {
		logs.Warn("web: insecure no-auth mode enabled")
	}
	s.engine.Use(s.otelMiddleware(), s.recoveryMiddleware(), s.bodyLimitMiddleware())
	s.Routes()
	return s
}

// Close marks /readyz unready and signals active SSE streams to cancel and drain.
func (s *Server) Close() error {
	s.draining.Store(true)
	s.drainOnce.Do(func() { close(s.drainCh) })
	return nil
}

// Routes registers every endpoint; idempotent, ready right after New.
func (s *Server) Routes() *gin.Engine {
	s.routesOnce.Do(s.registerRoutes)
	return s.engine
}

func (s *Server) registerRoutes() {
	s.engine.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	s.engine.GET("/readyz", s.getReadyz)
	api := s.engine.Group("/api", s.authMiddleware(), s.rateLimitMiddleware())
	api.GET("/capabilities", s.getCapabilities)
	api.POST("/agents", s.createAgent)
	api.GET("/agents", s.listAgents)
	api.GET("/agents/:id", s.getAgent)
	api.PATCH("/agents/:id", s.patchAgent)
	api.DELETE("/agents/:id", s.deleteAgent)
	api.GET("/agents/:id/messages", s.getAgentMessages)
	api.POST("/agents/:id/runs", s.runAgent)
	api.GET("/agents/:id/approvals", s.listApprovals)
	api.POST("/agents/:id/approvals/:callID", s.resolveApproval)
	api.GET("/agents/:id/routines", s.listRoutines)
	api.POST("/agents/:id/routines", s.createRoutine)
	api.DELETE("/agents/:id/routines/:routineID", s.deleteRoutine)
	api.POST("/agents/:id/routines/:routineID/run", s.runRoutine)
	s.registerUIRoutes()
}

func (s *Server) getReadyz(c *gin.Context) {
	if s.draining.Load() {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "draining", "error": "server is shutting down"})
		return
	}
	if s.buses == nil || s.buses.Closed() {
		c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not_ready", "error": "bus manager closed"})
		return
	}
	if s.readyCheck != nil {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
		defer cancel()
		if err := s.readyCheck(ctx); err != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": "not_ready", "error": err.Error()})
			return
		}
	}
	c.JSON(http.StatusOK, gin.H{"status": "ready"})
}

func withDefaultTimeout(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d)
}

func bindJSON(c *gin.Context, dst any) bool {
	if err := c.ShouldBindJSON(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			jsonError(c, http.StatusRequestEntityTooLarge, "request body exceeds maximum allowed size")
			return false
		}
		jsonError(c, http.StatusBadRequest, "invalid request payload")
		return false
	}
	return true
}

func jsonError(c *gin.Context, status int, msg string) {
	c.JSON(status, gin.H{"error": msg})
}

func writeStatusError(c *gin.Context, err error, writeErr func(*gin.Context, int, string)) {
	status, msg := rpc.StatusCode(err)
	writeErr(c, status, msg)
}

func (s *Server) resolveAgent(c *gin.Context, writeErr func(*gin.Context, int, string)) (id, tenant string, ok bool) {
	id = c.Param("id")
	tenant, err := s.resolveTenant(c.Request.Context(), callerFromContext(c), id)
	if err != nil {
		writeStatusError(c, err, writeErr)
		return "", "", false
	}
	return id, tenant, true
}

func (s *Server) forgetOn404(id string, writeErr func(*gin.Context, int, string)) func(*gin.Context, int, string) {
	return func(c *gin.Context, status int, msg string) {
		if status == http.StatusNotFound {
			s.forgetTenant(id)
		}
		writeErr(c, status, msg)
	}
}

func callAgent[Req, Resp any](
	s *Server,
	c *gin.Context,
	tenant string,
	event bus.Type,
	req Req,
	writeErr func(*gin.Context, int, string),
) (Resp, bool) {
	resp, err := rpc.Call[Req, Resp](c.Request.Context(), s.buses.Bus(tenant), event, req)
	if err != nil {
		writeStatusError(c, err, writeErr)
		var zero Resp
		return zero, false
	}
	return resp, true
}

func (s *Server) deleteAgentSession(c *gin.Context, writeErr func(*gin.Context, int, string)) (string, bool) {
	id, tenant, ok := s.resolveAgent(c, writeErr)
	if !ok {
		return "", false
	}
	deleted, ok := callAgent[webproto.SessionDeleteRequest, webproto.SessionDeleteReply](
		s, c, tenant, rpc.EventSessionDelete, webproto.SessionDeleteRequest{ID: id}, s.forgetOn404(id, writeErr),
	)
	if !ok {
		return "", false
	}
	s.forgetTenant(id)
	if deleted.Remaining == 0 {
		s.buses.CloseTenant(tenant)
	}
	return id, true
}

func (s *Server) deleteAgentRoutine(c *gin.Context, writeErr func(*gin.Context, int, string)) (id, tenant string, ok bool) {
	id, tenant, ok = s.resolveAgent(c, writeErr)
	if !ok {
		return "", "", false
	}
	if _, ok = callAgent[webproto.RoutineDeleteRequest, struct{}](
		s, c, tenant, rpc.EventRoutineDelete, webproto.RoutineDeleteRequest{
			ID:        id,
			RoutineID: c.Param("routineID"),
		}, writeErr,
	); !ok {
		return "", "", false
	}
	return id, tenant, true
}
