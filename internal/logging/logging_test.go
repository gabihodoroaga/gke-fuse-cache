package logging

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestGCPHandlerSeverityAndMessageMapping(t *testing.T) {
	tests := []struct {
		name         string
		level        slog.Level
		wantSeverity string
	}{
		{name: "debug", level: slog.LevelDebug, wantSeverity: "DEBUG"},
		{name: "info", level: slog.LevelInfo, wantSeverity: "INFO"},
		{name: "warn_to_warning", level: slog.LevelWarn, wantSeverity: "WARNING"},
		{name: "error", level: slog.LevelError, wantSeverity: "ERROR"},
		{name: "critical", level: LevelCritical, wantSeverity: "CRITICAL"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := NewLogger(&buf, &Options{Level: slog.LevelDebug})

			logger.Log(context.Background(), tc.level, "hello gcp",
				slog.String("component", "cache-server"),
				slog.Int("count", 3),
			)

			var entry map[string]any
			if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
				t.Fatalf("unmarshal log line %q: %v", buf.String(), err)
			}

			if got, _ := entry["severity"].(string); got != tc.wantSeverity {
				t.Errorf("severity = %q, want %q (line: %s)", got, tc.wantSeverity, buf.String())
			}
			if got, _ := entry["message"].(string); got != "hello gcp" {
				t.Errorf("message = %q, want %q", got, "hello gcp")
			}
			if _, exists := entry["msg"]; exists {
				t.Errorf("unexpected default key \"msg\" in %s", buf.String())
			}
			if _, exists := entry["level"]; exists {
				t.Errorf("unexpected default key \"level\" in %s", buf.String())
			}
			if _, exists := entry["time"]; !exists {
				t.Errorf("expected \"time\" key in %s", buf.String())
			}
			if got, _ := entry["component"].(string); got != "cache-server" {
				t.Errorf("component = %q, want %q", got, "cache-server")
			}
		})
	}
}

func TestGCPHandlerPreservesNestedGroupKeys(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(&buf, &Options{Level: slog.LevelInfo})

	logger.Info("outer", slog.Group("payload",
		slog.String("msg", "inner msg"),
		slog.String("level", "inner level"),
	))

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if entry["message"] != "outer" {
		t.Fatalf("message = %v, want outer", entry["message"])
	}
	payload, ok := entry["payload"].(map[string]any)
	if !ok {
		t.Fatalf("payload group missing or wrong type: %T", entry["payload"])
	}
	if payload["msg"] != "inner msg" || payload["level"] != "inner level" {
		t.Errorf("nested group keys were unexpectedly rewritten: %+v", payload)
	}
}

func TestGCPHandlerSourceLocation(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(&buf, &Options{Level: slog.LevelInfo, AddSource: true})
	logger.Info("with source")

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if _, ok := entry["logging.googleapis.com/sourceLocation"]; !ok {
		t.Errorf("expected logging.googleapis.com/sourceLocation in %s", strings.TrimSpace(buf.String()))
	}
	if _, exists := entry["source"]; exists {
		t.Errorf("unexpected default \"source\" key in %s", buf.String())
	}
}

func TestLevelFromEnv(t *testing.T) {
	cases := []struct {
		env  string
		ok   bool
		want slog.Level
	}{
		{env: "", ok: false, want: slog.LevelInfo},
		{env: "debug", ok: true, want: slog.LevelDebug},
		{env: "WARNING", ok: true, want: slog.LevelWarn},
		{env: "warn", ok: true, want: slog.LevelWarn},
		{env: "error", ok: true, want: slog.LevelError},
		{env: "critical", ok: true, want: LevelCritical},
		{env: "invalid", ok: true, want: slog.LevelInfo},
	}

	for _, tc := range cases {
		got := LevelFromEnv(func(k string) (string, bool) {
			if k == "LOG_LEVEL" {
				return tc.env, tc.ok
			}
			return "", false
		})
		if got != tc.want {
			t.Errorf("LevelFromEnv(%q, %v) = %v, want %v", tc.env, tc.ok, got, tc.want)
		}
	}
}
