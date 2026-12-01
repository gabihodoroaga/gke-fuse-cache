package logging

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
)

// LevelCritical maps to GCP Cloud Logging's CRITICAL severity.
const LevelCritical = slog.LevelError + 4

// Options configures the GCP Cloud Logging slog handler.
type Options struct {
	Level     slog.Leveler
	AddSource bool
}

// NewGCPHandler returns a JSON slog.Handler formatted for GCP Cloud Logging
// (GKE logging agent / Fluent Bit), mapping "msg" -> "message",
// "level" -> "severity" (with Cloud Logging LogSeverity names), and
// "source" -> "logging.googleapis.com/sourceLocation".
func NewGCPHandler(w io.Writer, opts *Options) slog.Handler {
	if w == nil {
		w = os.Stdout
	}
	var level slog.Leveler = slog.LevelInfo
	var addSource bool
	if opts != nil {
		if opts.Level != nil {
			level = opts.Level
		}
		addSource = opts.AddSource
	}

	return slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:     level,
		AddSource: addSource,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) > 0 {
				return a
			}
			switch a.Key {
			case slog.MessageKey:
				a.Key = "message"
			case slog.LevelKey:
				a.Key = "severity"
				if lvl, ok := a.Value.Any().(slog.Level); ok {
					a.Value = slog.StringValue(SeverityString(lvl))
				}
			case slog.SourceKey:
				a.Key = "logging.googleapis.com/sourceLocation"
			}
			return a
		},
	})
}

// NewLogger constructs a *slog.Logger using NewGCPHandler.
func NewLogger(w io.Writer, opts *Options) *slog.Logger {
	return slog.New(NewGCPHandler(w, opts))
}

// InitDefault creates a GCP-formatted logger, sets it as the process-wide
// slog default (which also routes stdlib log calls), and returns it.
func InitDefault(w io.Writer, opts *Options) *slog.Logger {
	logger := NewLogger(w, opts)
	slog.SetDefault(logger)
	return logger
}

// SeverityString maps a slog.Level to its GCP Cloud Logging LogSeverity name.
func SeverityString(level slog.Level) string {
	switch {
	case level < slog.LevelInfo:
		return "DEBUG"
	case level < slog.LevelWarn:
		return "INFO"
	case level < slog.LevelError:
		return "WARNING"
	case level < LevelCritical:
		return "ERROR"
	default:
		return "CRITICAL"
	}
}

// ParseLevel parses a log level string (case-insensitive) into a slog.Level.
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "DEBUG":
		return slog.LevelDebug, nil
	case "INFO":
		return slog.LevelInfo, nil
	case "WARN", "WARNING":
		return slog.LevelWarn, nil
	case "ERROR":
		return slog.LevelError, nil
	case "CRITICAL":
		return LevelCritical, nil
	default:
		return slog.LevelInfo, fmt.Errorf("unknown log level %q", s)
	}
}

// LevelFromEnv reads LOG_LEVEL using lookup (defaulting to os.LookupEnv if nil)
// and returns the parsed slog.Level, falling back to slog.LevelInfo when unset
// or invalid.
func LevelFromEnv(lookup func(string) (string, bool)) slog.Level {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	raw, ok := lookup("LOG_LEVEL")
	if !ok || strings.TrimSpace(raw) == "" {
		return slog.LevelInfo
	}
	lvl, err := ParseLevel(raw)
	if err != nil {
		return slog.LevelInfo
	}
	return lvl
}
