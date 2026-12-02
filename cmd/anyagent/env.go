package main

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"anyagent/pkg/bus"
	"anyagent/pkg/config"
	"anyagent/pkg/sandbox"
	"anyagent/pkg/web"
)

type appConfig struct {
	addr                 string
	webAuthTokens        map[string]string
	webAuthToken         string
	webAllowInsecureAuth bool
	busListen            string
	busRemote            string
	busAuthToken         string
	busAllowInsecureAuth bool
	busAllowCloseTenant  bool

	sandboxMode     string
	k8sAPIServer    string
	k8sNamespace    string
	workerImage     string
	runtimeClass    string
	k8sWarmPool     string
	restoreStrategy string

	seaweedFilerURL string
	seaweedPrefix   string
	nodeAgentPort   int
	nodeAgentToken  string
	runscBin        string
	runscRoot       string
	bundleRoot      string
	containerID     string
	workspace       string

	etcdEndpoints []string
	etcdPrefix    string
	etcdInterval  time.Duration

	rateLimitRPS   float64
	rateLimitBurst int
}

func loadConfig() (appConfig, error) {
	interval, err := time.ParseDuration(cmp.Or(os.Getenv("ANYAGENT_ETCD_INTERVAL"), "5s"))
	if err != nil {
		return appConfig{}, fmt.Errorf("parse ANYAGENT_ETCD_INTERVAL: %w", err)
	}

	busListen := os.Getenv("ANYAGENT_BUS_LISTEN")
	busRemote := os.Getenv("ANYAGENT_BUS_ADDR")
	if busListen != "" && busRemote != "" {
		return appConfig{}, errors.New("ANYAGENT_BUS_LISTEN and ANYAGENT_BUS_ADDR are mutually exclusive")
	}

	defaultMode := "local"
	if busRemote != "" {
		defaultMode = "none"
	}
	sandboxMode := cmp.Or(os.Getenv("ANYAGENT_SANDBOX_MODE"), defaultMode)
	switch sandboxMode {
	case "local", "k8s", "none":
	default:
		return appConfig{}, fmt.Errorf("invalid ANYAGENT_SANDBOX_MODE %q (want local, k8s, or none)", sandboxMode)
	}

	nodePort := 9091
	if rawPort := strings.TrimSpace(os.Getenv("ANYAGENT_NODE_AGENT_PORT")); rawPort != "" {
		p, err := strconv.Atoi(rawPort)
		if err != nil {
			return appConfig{}, fmt.Errorf("invalid ANYAGENT_NODE_AGENT_PORT %q: %w", rawPort, err)
		}
		if p <= 0 || p > 65535 {
			return appConfig{}, fmt.Errorf("invalid ANYAGENT_NODE_AGENT_PORT %q: must be between 1 and 65535", rawPort)
		}
		nodePort = p
	}

	var rps float64
	var burst int
	if rawRPS := strings.TrimSpace(os.Getenv("ANYAGENT_RATE_LIMIT_RPS")); rawRPS != "" {
		v, err := strconv.ParseFloat(rawRPS, 64)
		if err != nil {
			return appConfig{}, fmt.Errorf("invalid ANYAGENT_RATE_LIMIT_RPS %q: %w", rawRPS, err)
		}
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return appConfig{}, fmt.Errorf("invalid ANYAGENT_RATE_LIMIT_RPS %q: must be finite and >= 0", rawRPS)
		}
		rps = v
		if rawBurst := strings.TrimSpace(os.Getenv("ANYAGENT_RATE_LIMIT_BURST")); rawBurst != "" {
			b, err := strconv.Atoi(rawBurst)
			if err != nil {
				return appConfig{}, fmt.Errorf("invalid ANYAGENT_RATE_LIMIT_BURST %q: %w", rawBurst, err)
			}
			if b < 0 {
				return appConfig{}, fmt.Errorf("invalid ANYAGENT_RATE_LIMIT_BURST %q: must be >= 0", rawBurst)
			}
			burst = b
		}
	}

	warmPool := strings.TrimSpace(os.Getenv("ANYAGENT_K8S_WARM_POOL"))
	defaultStrategy := "shim"
	if warmPool != "" {
		defaultStrategy = "node-agent"
	}
	restoreStrategy := cmp.Or(strings.TrimSpace(os.Getenv("ANYAGENT_RESTORE_STRATEGY")), defaultStrategy)
	switch restoreStrategy {
	case "shim", "node-agent":
	default:
		return appConfig{}, fmt.Errorf("invalid ANYAGENT_RESTORE_STRATEGY %q (want shim or node-agent)", restoreStrategy)
	}
	if warmPool != "" && restoreStrategy == "shim" {
		return appConfig{}, errors.New("ANYAGENT_RESTORE_STRATEGY=shim is incompatible with ANYAGENT_K8S_WARM_POOL (use node-agent)")
	}

	allowInsecureBus, err := parseOptionalBool("ANYAGENT_BUS_ALLOW_INSECURE_NO_AUTH")
	if err != nil {
		return appConfig{}, err
	}
	allowCloseTenant, err := parseOptionalBool("ANYAGENT_BUS_ALLOW_CLOSE_TENANT")
	if err != nil {
		return appConfig{}, err
	}
	webAuthTokens, err := parseTokenTenants(os.Getenv("ANYAGENT_WEB_AUTH_TOKENS"))
	if err != nil {
		return appConfig{}, fmt.Errorf("parse ANYAGENT_WEB_AUTH_TOKENS: %w", err)
	}
	webAuthToken := strings.TrimSpace(os.Getenv("ANYAGENT_WEB_AUTH_TOKEN"))
	allowInsecureWeb, err := parseOptionalBool("ANYAGENT_WEB_ALLOW_INSECURE_NO_AUTH")
	if err != nil {
		return appConfig{}, err
	}
	if len(webAuthTokens) == 0 && webAuthToken == "" && !allowInsecureWeb {
		return appConfig{}, errors.New("ANYAGENT_WEB_AUTH_TOKENS or ANYAGENT_WEB_AUTH_TOKEN is required (set ANYAGENT_WEB_ALLOW_INSECURE_NO_AUTH=1 for insecure dev mode)")
	}
	return appConfig{
		addr:                 cmp.Or(os.Getenv("ANYAGENT_ADDR"), ":8080"),
		webAuthTokens:        webAuthTokens,
		webAuthToken:         webAuthToken,
		webAllowInsecureAuth: allowInsecureWeb,
		busListen:            busListen,
		busRemote:            busRemote,
		busAuthToken:         os.Getenv("ANYAGENT_BUS_AUTH_TOKEN"),
		busAllowInsecureAuth: allowInsecureBus,
		busAllowCloseTenant:  allowCloseTenant,
		sandboxMode:          sandboxMode,
		k8sAPIServer:         os.Getenv("ANYAGENT_K8S_API_SERVER"),
		k8sNamespace:         cmp.Or(os.Getenv("ANYAGENT_K8S_NAMESPACE"), "anyagent"),
		workerImage:          cmp.Or(os.Getenv("ANYAGENT_WORKER_IMAGE"), "anyagent:latest"),
		runtimeClass:         cmp.Or(os.Getenv("ANYAGENT_RUNTIME_CLASS"), sandbox.GVisorRuntimeClass),
		k8sWarmPool:          warmPool,
		restoreStrategy:      restoreStrategy,
		seaweedFilerURL:      os.Getenv("ANYAGENT_SEAWEEDFS_FILER_URL"),
		seaweedPrefix:        cmp.Or(os.Getenv("ANYAGENT_SEAWEEDFS_PREFIX"), "/checkpoints"),
		nodeAgentPort:        nodePort,
		nodeAgentToken:       os.Getenv("ANYAGENT_NODE_AGENT_TOKEN"),
		runscBin:             cmp.Or(os.Getenv("ANYAGENT_RUNSC_BIN"), "runsc"),
		runscRoot:            os.Getenv("ANYAGENT_RUNSC_ROOT"),
		bundleRoot:           os.Getenv("ANYAGENT_CONTAINERD_BUNDLE_ROOT"),
		containerID:          os.Getenv("ANYAGENT_CONTAINER_ID"),
		workspace:            os.Getenv("ANYAGENT_WORKSPACE"),
		etcdEndpoints:        strings.Split(cmp.Or(os.Getenv("ANYAGENT_ETCD_ENDPOINTS"), "localhost:2379"), ","),
		etcdPrefix:           cmp.Or(os.Getenv("ANYAGENT_ETCD_PREFIX"), config.DefaultPrefix),
		etcdInterval:         interval,
		rateLimitRPS:         rps,
		rateLimitBurst:       burst,
	}, nil
}

func parseTokenTenants(raw string) (map[string]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, entry := range strings.Split(raw, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		tok, tenant, ok := strings.Cut(entry, "=")
		tok = strings.TrimSpace(tok)
		tenant = strings.TrimSpace(tenant)
		if !ok || tok == "" || tenant == "" {
			return nil, fmt.Errorf("invalid token mapping %q (want <token>=<tenantID>)", entry)
		}
		out[tok] = tenant
	}
	return out, nil
}

func parseOptionalBool(key string) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return false, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid %s %q: %w", key, raw, err)
	}
	return v, nil
}

func (c appConfig) webOptions() []web.Option {
	var opts []web.Option
	tokens := maps.Clone(c.webAuthTokens)
	if c.webAuthToken != "" {
		if tokens == nil {
			tokens = make(map[string]string, 1)
		}
		if _, exists := tokens[c.webAuthToken]; !exists {
			tokens[c.webAuthToken] = web.TenantWildcard
		}
	}
	if len(tokens) > 0 {
		opts = append(opts, web.WithTokenTenants(tokens))
	} else if c.webAllowInsecureAuth {
		opts = append(opts, web.WithInsecureNoAuth())
	}
	if c.rateLimitRPS > 0 {
		opts = append(opts, web.WithRateLimit(c.rateLimitRPS, c.rateLimitBurst))
	}
	return opts
}

func buildBusServerOptions(authToken string, allowInsecureNoAuth, allowCloseTenant bool) ([]bus.ServerOption, error) {
	token := strings.TrimSpace(authToken)
	if token == "" && !allowInsecureNoAuth {
		return nil, errors.New("ANYAGENT_BUS_AUTH_TOKEN is required when ANYAGENT_BUS_LISTEN is set (set ANYAGENT_BUS_ALLOW_INSECURE_NO_AUTH=1 for insecure dev mode)")
	}
	opts := []bus.ServerOption{bus.WithRequireTenantHeader()}
	if token != "" {
		opts = append(opts, bus.WithServerAuthToken(token))
	}
	if !allowCloseTenant {
		opts = append(opts, bus.WithDisableCloseTenant())
	}
	return opts, nil
}

func otelWorkerEnv() []sandbox.EnvVar {
	var out []sandbox.EnvVar
	hasOTLP := false
	for _, kv := range os.Environ() {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || !strings.HasPrefix(k, "OTEL_") || k == "OTEL_SERVICE_NAME" {
			continue
		}
		out = append(out, sandbox.EnvVar{Name: k, Value: v})
		if strings.HasPrefix(k, "OTEL_EXPORTER_OTLP_") {
			hasOTLP = true
		}
	}
	if hasOTLP {
		out = append(out, sandbox.EnvVar{Name: "OTEL_SERVICE_NAME", Value: "anyagent-worker"})
	}
	return out
}
