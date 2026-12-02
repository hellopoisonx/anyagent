package web

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"

	"anyagent/pkg/bus"
	"anyagent/pkg/logs"
)

const (
	// TenantWildcard maps a bearer token in WithTokenTenants / NewTokenAuthenticator
	// to multi-tenant admin access (optionally scoped per request via X-Anyagent-Tenant).
	TenantWildcard = "*"

	callerContextKey = "anyagent.caller"
)

var (
	errMissingBearerToken = errors.New("missing bearer token")
	errInvalidBearerToken = errors.New("invalid bearer token")
)

// Caller identifies the authenticated principal and tenant scope of an HTTP request.
type Caller struct {
	Subject    string
	TenantID   string
	AllTenants bool
}

// Authenticator validates an incoming HTTP request and returns its Caller.
type Authenticator func(r *http.Request) (Caller, error)

// WithAuthenticator configures request authentication for /api/* and /ui/*.
func WithAuthenticator(fn Authenticator) Option {
	return func(s *Server) {
		s.auth = fn
	}
}

type tokenTenantEntry struct {
	token  []byte
	tenant string
}

// NewTokenAuthenticator returns an Authenticator that validates
// Authorization: Bearer <token> headers against a static token-to-tenant map
// using constant-time comparison. Mapping a token to TenantWildcard ("*")
// grants multi-tenant admin access (or scopes to X-Anyagent-Tenant when set).
func NewTokenAuthenticator(tokens map[string]string) Authenticator {
	entries := make([]tokenTenantEntry, 0, len(tokens))
	for tok, tenant := range tokens {
		tok = strings.TrimSpace(tok)
		tenant = strings.TrimSpace(tenant)
		if tok == "" || tenant == "" {
			continue
		}
		entries = append(entries, tokenTenantEntry{
			token:  []byte(tok),
			tenant: tenant,
		})
	}
	return func(r *http.Request) (Caller, error) {
		got, ok := bearerToken(r.Header.Get("Authorization"))
		if !ok {
			return Caller{}, errMissingBearerToken
		}
		gotBytes := []byte(got)
		matchedTenant := ""
		matched := false
		for _, e := range entries {
			if subtle.ConstantTimeCompare(gotBytes, e.token) == 1 {
				matched = true
				matchedTenant = e.tenant
			}
		}
		if !matched {
			return Caller{}, errInvalidBearerToken
		}
		if matchedTenant == TenantWildcard {
			if hdr := strings.TrimSpace(r.Header.Get(bus.HeaderTenantID)); hdr != "" {
				return Caller{Subject: "admin-token", TenantID: hdr}, nil
			}
			return Caller{Subject: "admin-token", AllTenants: true}, nil
		}
		return Caller{Subject: "token", TenantID: matchedTenant}, nil
	}
}

// WithTokenTenants authenticates Authorization: Bearer <token> requests against
// a static token-to-tenant map using constant-time comparison.
func WithTokenTenants(tokens map[string]string) Option {
	return WithAuthenticator(NewTokenAuthenticator(tokens))
}

// WithStaticAdminToken authenticates Authorization: Bearer <token> requests
// against a single static admin token with TenantWildcard ("*") scope.
func WithStaticAdminToken(token string) Option {
	return WithTokenTenants(map[string]string{token: TenantWildcard})
}

// WithInsecureNoAuth explicitly opts into unauthenticated HTTP access for local
// development and tests. When X-Anyagent-Tenant is sent, requests are still
// scoped to that tenant.
func WithInsecureNoAuth() Option {
	return func(s *Server) {
		s.allowInsecureNoAuth = true
	}
}

func bearerToken(header string) (string, bool) {
	raw, ok := strings.CutPrefix(header, "Bearer ")
	if !ok {
		return "", false
	}
	tok := strings.TrimSpace(raw)
	if tok == "" {
		return "", false
	}
	return tok, true
}

func authRejectionReason(err error) string {
	switch {
	case errors.Is(err, errMissingBearerToken):
		return "missing_bearer_token"
	case errors.Is(err, errInvalidBearerToken):
		return "invalid_bearer_token"
	default:
		return "auth_failed"
	}
}

func rejectAuth(c *gin.Context, status int, clientMsg, logMsg, reason string, extra ...zap.Field) {
	fields := make([]zap.Field, 0, 5+len(extra))
	fields = append(fields,
		zap.String("method", c.Request.Method),
		zap.String("route", requestRoute(c)),
		zap.Int("status", status),
		zap.String("reason", reason),
		zap.String("client_ip", c.ClientIP()),
	)
	fields = append(fields, extra...)
	logs.FromContext(c.Request.Context()).Warn(logMsg, fields...)
	c.AbortWithStatusJSON(status, gin.H{"error": clientMsg})
}

func (s *Server) authMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		hdr := strings.TrimSpace(c.GetHeader(bus.HeaderTenantID))

		var caller Caller
		if s.auth == nil {
			if !s.allowInsecureNoAuth {
				rejectAuth(c, http.StatusUnauthorized, "unauthorized", "web: auth rejected", "auth_not_configured")
				return
			}
			if hdr != "" {
				if err := bus.ValidateTenantID(hdr); err != nil {
					rejectAuth(c, http.StatusBadRequest, "invalid tenant ID", "web: invalid tenant header", "invalid_tenant_id",
						zap.String("subject", "insecure-dev"),
					)
					return
				}
				caller = Caller{Subject: "insecure-dev", TenantID: hdr}
			} else {
				caller = Caller{Subject: "insecure-dev", AllTenants: true}
			}
		} else {
			var err error
			caller, err = s.auth(c.Request)
			if err != nil {
				rejectAuth(c, http.StatusUnauthorized, "unauthorized", "web: auth rejected", authRejectionReason(err))
				return
			}
			caller.TenantID = strings.TrimSpace(caller.TenantID)
			if !caller.AllTenants && caller.TenantID == "" {
				rejectAuth(c, http.StatusUnauthorized, "unauthorized", "web: auth rejected", "empty_tenant_scope",
					zap.String("subject", caller.Subject),
				)
				return
			}
			if hdr != "" {
				if err := bus.ValidateTenantID(hdr); err != nil {
					rejectAuth(c, http.StatusBadRequest, "invalid tenant ID", "web: invalid tenant header", "invalid_tenant_id",
						zap.String("subject", caller.Subject),
					)
					return
				}
			}
			if caller.TenantID != "" {
				if err := bus.ValidateTenantID(caller.TenantID); err != nil {
					rejectAuth(c, http.StatusBadRequest, "invalid tenant ID", "web: invalid caller tenant", "invalid_tenant_id",
						zap.String("subject", caller.Subject),
					)
					return
				}
			}
			if !caller.AllTenants && hdr != "" && hdr != caller.TenantID {
				rejectAuth(c, http.StatusForbidden, "forbidden: tenant mismatch", "web: auth forbidden", "tenant_mismatch",
					zap.String("subject", caller.Subject),
					zap.String("caller_tenant", caller.TenantID),
					zap.String("requested_tenant", hdr),
				)
				return
			}
			if caller.AllTenants || caller.Subject == "admin-token" {
				logs.FromContext(c.Request.Context()).Info("web: admin request authorized",
					zap.String("method", c.Request.Method),
					zap.String("route", requestRoute(c)),
					zap.String("subject", caller.Subject),
					zap.String("tenant", caller.TenantID),
					zap.Bool("all_tenants", caller.AllTenants),
					zap.String("client_ip", c.ClientIP()),
				)
			}
		}
		c.Set(callerContextKey, caller)
		c.Next()
	}
}

func callerFromContext(c *gin.Context) Caller {
	if v, ok := c.Get(callerContextKey); ok {
		if caller, ok := v.(Caller); ok {
			return caller
		}
	}
	return Caller{}
}
