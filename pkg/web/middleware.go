package web

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"golang.org/x/time/rate"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
	"anyagent/pkg/telemetry"
)

const (
	defaultMaxBodyBytes int64 = 4 << 20
	maxTrackedLimiters        = 4096
)

// WithMaxBodyBytes caps incoming HTTP request body size (default 4 MiB).
func WithMaxBodyBytes(n int64) Option {
	return func(s *Server) {
		if n > 0 {
			s.maxBodyBytes = n
		}
	}
}

// WithRateLimit enables per-client token-bucket rate limiting when rps > 0.
func WithRateLimit(rps float64, burst int) Option {
	return func(s *Server) {
		if rps > 0 {
			if burst <= 0 {
				burst = max(1, int(rps))
			}
			s.rateRPS = rps
			s.rateBurst = burst
		}
	}
}

type webMetrics struct {
	httpReqDuration metric.Float64Histogram
}

func newWebMetrics() webMetrics {
	m := otel.Meter("anyagent/web")
	httpReqDuration, _ := m.Float64Histogram(
		"http.server.request.duration",
		metric.WithUnit("s"),
		metric.WithDescription("HTTP server request duration"),
	)
	return webMetrics{httpReqDuration: httpReqDuration}
}

func isProbeOrStatic(path string) bool {
	return path == "/healthz" || path == "/readyz" || strings.HasPrefix(path, "/static/")
}

func requestRoute(c *gin.Context) string {
	if route := c.FullPath(); route != "" {
		return route
	}
	return c.Request.URL.Path
}

func (s *Server) allowRequest(key string) bool {
	if s.rateRPS <= 0 {
		return true
	}
	if key == "" {
		key = "global"
	}
	s.limMu.Lock()
	lim, ok := s.limiters[key]
	if !ok {
		if len(s.limiters) >= maxTrackedLimiters {
			clear(s.limiters)
		}
		lim = rate.NewLimiter(rate.Limit(s.rateRPS), s.rateBurst)
		s.limiters[key] = lim
	}
	s.limMu.Unlock()
	return lim.Allow()
}

func (s *Server) bodyLimitMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if isProbeOrStatic(c.Request.URL.Path) {
			c.Next()
			return
		}
		if s.maxBodyBytes > 0 && c.Request.Body != nil {
			if c.Request.ContentLength > s.maxBodyBytes {
				c.AbortWithStatusJSON(http.StatusRequestEntityTooLarge, gin.H{"error": "request body exceeds maximum allowed size"})
				return
			}
			c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, s.maxBodyBytes)
		}
		c.Next()
	}
}

func (s *Server) rateLimitMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if s.rateRPS > 0 {
			key := callerFromContext(c).TenantID
			if key == "" {
				key = c.ClientIP()
			}
			if !s.allowRequest(key) {
				c.Header("Retry-After", "1")
				c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{"error": "rate limit exceeded"})
				return
			}
		}
		c.Next()
	}
}

func (s *Server) recoveryMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if r := recover(); r != nil {
				ctx := c.Request.Context()
				route := requestRoute(c)
				span := trace.SpanFromContext(ctx)
				span.RecordError(fmt.Errorf("panic: %v", r))
				span.SetStatus(codes.Error, "panic recovered")
				logs.FromContext(ctx).Error("http: panic recovered",
					zap.String("method", c.Request.Method),
					zap.String("route", route),
					zap.Any("panic", r),
					zap.Stack("stack"),
				)
				if !c.Writer.Written() {
					c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
				} else {
					c.Abort()
				}
			}
		}()
		c.Next()
	}
}

func (s *Server) otelMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if isProbeOrStatic(c.Request.URL.Path) {
			c.Next()
			return
		}
		start := time.Now()
		ctx := telemetry.ExtractHeaders(c.Request.Context(), c.Request.Header)
		route := requestRoute(c)
		ctx, span := otel.Tracer("anyagent/web").Start(ctx, c.Request.Method+" "+route,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("http.request.method", c.Request.Method),
				attribute.String("http.route", route),
				attribute.String("url.path", c.Request.URL.Path),
			),
		)
		defer span.End()

		traceID := ""
		if sc := span.SpanContext(); sc.IsValid() {
			traceID = sc.TraceID().String()
		} else {
			traceID = bus.NewCorrelationID()
			ctx = bus.WithCorrelationID(ctx, traceID)
		}
		c.Writer.Header().Set("X-Trace-ID", traceID)

		c.Request = c.Request.WithContext(ctx)
		c.Next()

		status := c.Writer.Status()
		elapsed := time.Since(start)
		span.SetAttributes(attribute.Int("http.response.status_code", status))
		if status >= http.StatusInternalServerError {
			span.SetStatus(codes.Error, http.StatusText(status))
		}
		s.metrics.httpReqDuration.Record(ctx, elapsed.Seconds(), metric.WithAttributes(
			attribute.String("http.request.method", c.Request.Method),
			attribute.String("http.route", route),
			attribute.Int("http.response.status_code", status),
		))
		fields := []zap.Field{
			logs.TraceField(ctx),
			zap.String("method", c.Request.Method),
			zap.String("route", route),
			zap.Int("status", status),
			zap.Int("response_bytes", max(0, c.Writer.Size())),
			zap.Duration("elapsed", elapsed),
		}
		if caller := callerFromContext(c); caller.Subject != "" {
			fields = append(fields,
				zap.String("subject", caller.Subject),
				zap.String("tenant", caller.TenantID),
				zap.Bool("all_tenants", caller.AllTenants),
			)
		}
		logs.Info("http: request completed", fields...)
	}
}
