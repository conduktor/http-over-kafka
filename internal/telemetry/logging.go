package telemetry

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
)

const (
	// LogFormatEnv selects stderr structured log encoding: "json" (default) or "text".
	LogFormatEnv = "HOK_LOG_FORMAT"
	// LogLevelEnv selects minimum log level: "debug", "info" (default), "warn", or "error".
	LogLevelEnv = "HOK_LOG_LEVEL"
)

// LoggerFromEnv constructs a structured slog.Logger writing to os.Stderr
// according to HOK_LOG_FORMAT (default "json") and HOK_LOG_LEVEL (default
// "info"), and installs it as slog.Default().
func LoggerFromEnv() (*slog.Logger, error) {
	return NewLogger(os.Stderr, os.Getenv(LogFormatEnv), os.Getenv(LogLevelEnv), true)
}

// NewLogger constructs a structured slog.Logger writing to w with the given
// format ("json" or "text") and level ("debug", "info", "warn", "error").
func NewLogger(w io.Writer, format, levelStr string, setDefault bool) (*slog.Logger, error) {
	if w == nil {
		w = os.Stderr
	}
	var level slog.Level
	switch strings.ToLower(strings.TrimSpace(levelStr)) {
	case "", "info":
		level = slog.LevelInfo
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		return nil, fmt.Errorf("%s %q: want debug, info, warn, or error", LogLevelEnv, levelStr)
	}

	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", "json":
		handler = slog.NewJSONHandler(w, opts)
	case "text":
		handler = slog.NewTextHandler(w, opts)
	default:
		return nil, fmt.Errorf("%s %q: want json or text", LogFormatEnv, format)
	}

	l := slog.New(handler)
	if setDefault {
		slog.SetDefault(l)
	}
	return l, nil
}
