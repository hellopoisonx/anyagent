package logs

import (
	"io"
	"os"
	"strings"
	"sync/atomic"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var logger atomic.Pointer[zap.Logger]

type Option func(*config)

type config struct {
	level  zapcore.Level
	json   bool
	output io.Writer
}

func WithLevel(level zapcore.Level) Option { return func(c *config) { c.level = level } }

func WithJSON() Option { return func(c *config) { c.json = true } }

// WithOutput sets the destination. Default: os.Stderr.
func WithOutput(w io.Writer) Option { return func(c *config) { c.output = w } }

// Init (re)builds the singleton from opts. Intended to be called once at
// startup; safe to call again to replace it.
func Init(opts ...Option) *zap.Logger {
	c := config{
		level: defaultLevelFromEnv(),
		json:  defaultJSONFromEnv(),
	}
	for _, opt := range opts {
		opt(&c)
	}
	l := newLogger(c.level, c.json, c.output)
	logger.Store(l)
	return l
}

func defaultLevelFromEnv() zapcore.Level {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("ANYAGENT_LOG_LEVEL"))) {
	case "debug":
		return zapcore.DebugLevel
	case "warn", "warning":
		return zapcore.WarnLevel
	case "error":
		return zapcore.ErrorLevel
	default:
		return zapcore.InfoLevel
	}
}

func defaultJSONFromEnv() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv("ANYAGENT_LOG_FORMAT")), "json")
}

func newLogger(level zapcore.Level, json bool, out io.Writer) *zap.Logger {
	if out == nil {
		out = os.Stderr
	}
	var enc zapcore.Encoder
	if json {
		cfg := zap.NewProductionEncoderConfig()
		cfg.EncodeTime = zapcore.ISO8601TimeEncoder
		enc = zapcore.NewJSONEncoder(cfg)
	} else {
		cfg := zap.NewDevelopmentEncoderConfig()
		cfg.EncodeTime = zapcore.ISO8601TimeEncoder
		enc = zapcore.NewConsoleEncoder(cfg)
	}
	return zap.New(zapcore.NewTee(
		newLocalCore(zapcore.NewCore(enc, zapcore.AddSync(out), level)),
		newOTelCore(level),
	))
}

// L returns the process-wide logger. Never nil. If Init has not been called,
// L lazily installs a default Info-level console logger without reading
// environment variables (ANYAGENT_LOG_LEVEL/ANYAGENT_LOG_FORMAT are read only
// by Init).
func L() *zap.Logger {
	if l := logger.Load(); l != nil {
		return l
	}
	l := newLogger(zapcore.InfoLevel, false, os.Stderr)
	if logger.CompareAndSwap(nil, l) {
		return l
	}
	return logger.Load()
}

func With(fields ...zap.Field) *zap.Logger { return L().With(fields...) }

func Debug(msg string, fields ...zap.Field) { L().Debug(msg, fields...) }
func Info(msg string, fields ...zap.Field)  { L().Info(msg, fields...) }
func Warn(msg string, fields ...zap.Field)  { L().Warn(msg, fields...) }
func Error(msg string, fields ...zap.Field) { L().Error(msg, fields...) }

func Sync() error { return L().Sync() }
