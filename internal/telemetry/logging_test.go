package telemetry_test

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/conduktor/http-over-kafka/internal/telemetry"
)

func TestStructuredLoggerFormatsAndLevels(t *testing.T) {
	var buf bytes.Buffer
	l, err := telemetry.NewLogger(&buf, "", "info", false)
	if err != nil {
		t.Fatal(err)
	}
	l.Debug("suppressed debug")
	l.Info("gateway ready", "instance", "gw-0")

	var entry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &entry); err != nil {
		t.Fatalf("default logger must emit valid JSON: %v (%s)", err, buf.String())
	}
	if entry["msg"] != "gateway ready" || entry["instance"] != "gw-0" || entry["level"] != "INFO" {
		t.Fatalf("unexpected JSON log fields: %+v", entry)
	}

	buf.Reset()
	tl, err := telemetry.NewLogger(&buf, "text", "debug", false)
	if err != nil {
		t.Fatal(err)
	}
	tl.Debug("debug visible", "k", "v")
	if !strings.Contains(buf.String(), "level=DEBUG") || !strings.Contains(buf.String(), "k=v") {
		t.Fatalf("unexpected text log: %s", buf.String())
	}

	if _, err := telemetry.NewLogger(&buf, "xml", "info", false); err == nil {
		t.Fatal("expected invalid format error")
	}
	if _, err := telemetry.NewLogger(&buf, "json", "verbose", false); err == nil {
		t.Fatal("expected invalid level error")
	}
}
