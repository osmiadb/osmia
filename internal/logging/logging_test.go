package logging

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
)

func TestLogWritesOneJSONLine(t *testing.T) {
	var b bytes.Buffer
	l := New(&b, slog.LevelInfo)
	l.now = func() time.Time { return time.Date(2026, 11, 30, 10, 0, 0, 5000, time.FixedZone("x", 9*3600)) }
	l.Log(t.Context(), events.ServerStopping())
	l.Debug(t.Context(), "not written")
	if strings.Count(b.String(), "\n") != 1 {
		t.Fatalf("wrote %q, want one line", b.String())
	}
	var got map[string]any
	if err := json.Unmarshal(b.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"time": "2026-11-30T01:00:00.000005Z", "level": "info", "event": "server_stopping", "message": "server stopping"}
	if len(got) != len(want) {
		t.Errorf("line = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("line has %s = %v, want %v", k, got[k], v)
		}
	}
}

func TestDebugWritesAtTheLevelDebug(t *testing.T) {
	var b bytes.Buffer
	New(&b, slog.LevelDebug).Debug(t.Context(), "detail", slog.Int("n", 1))
	if !strings.Contains(b.String(), `"level":"debug"`) || !strings.Contains(b.String(), `"message":"detail"`) {
		t.Errorf("wrote %q, want a debug line with the message", b.String())
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("disk gone") }

func TestLogCountsFailedWrites(t *testing.T) {
	l := New(failingWriter{}, slog.LevelDebug)
	l.exit = func(code int) { t.Fatalf("exit(%d) after a line that is not an audit line", code) }
	l.Log(t.Context(), events.ServerStopping())
	l.Debug(t.Context(), "detail")
	if got := l.WriteFailures(); got != 2 {
		t.Errorf("WriteFailures = %d, want 2", got)
	}
}

// decodeLines decodes each line in b as a JSON object.
func decodeLines(t *testing.T, b []byte) []map[string]any {
	t.Helper()
	var lines []map[string]any
	for line := range strings.Lines(string(b)) {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("decode %q: %v", line, err)
		}
		lines = append(lines, m)
	}
	return lines
}

func TestAuditLineIgnoresTheLevelAndHasTheCategory(t *testing.T) {
	var b bytes.Buffer
	l := New(&b, slog.LevelError)
	l.Log(t.Context(), events.Audit(dberr.Sprintf("CREATE ROLE r"), []dberr.Msg{dberr.Sprintf("admin")}, nil, nil, nil, dberr.Sprintf("0af7651916cd43dd8448eb211c80319c"), nil, nil, nil, nil, nil, nil, nil))
	l.Log(t.Context(), events.ServerStopping())
	lines := decodeLines(t, b.Bytes())
	if len(lines) != 1 {
		t.Fatalf("wrote %d lines, want only the audit line: %q", len(lines), b.String())
	}
	if lines[0]["category"] != "audit" || lines[0]["event"] != "audit" || lines[0]["level"] != "info" {
		t.Errorf("audit line = %v, want category audit, event audit, level info", lines[0])
	}
}

func TestOtherLinesHaveNoCategory(t *testing.T) {
	var b bytes.Buffer
	New(&b, slog.LevelDebug).Log(t.Context(), events.ServerStopping())
	if _, ok := decodeLines(t, b.Bytes())[0]["category"]; ok {
		t.Errorf("line %q has the key category", b.String())
	}
}

// failAuditWriter fails the writes of audit lines, and keeps the other lines.
type failAuditWriter struct{ b bytes.Buffer }

func (w *failAuditWriter) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte(`"category":"audit"`)) {
		return 0, errors.New("disk gone")
	}
	return w.b.Write(p)
}

func TestAFailedAuditLineStopsTheProcess(t *testing.T) {
	var w failAuditWriter
	l := New(&w, slog.LevelInfo)
	code := -1
	l.exit = func(c int) { code = c }
	l.Log(t.Context(), events.Audit(dberr.Sprintf("CREATE ROLE r"), nil, nil, nil, nil, dberr.Sprintf("0af7651916cd43dd8448eb211c80319c"), nil, nil, nil, nil, nil, nil, nil))
	if code != 1 {
		t.Errorf("exit code = %d, want 1", code)
	}
	lines := decodeLines(t, w.b.Bytes())
	if len(lines) != 1 || lines[0]["event"] != "audit_write_failed" || lines[0]["level"] != "error" {
		t.Errorf("lines = %v, want one error line of audit_write_failed", lines)
	}
	if l.WriteFailures() != 1 {
		t.Errorf("WriteFailures = %d, want 1", l.WriteFailures())
	}
}

func TestLineGetsTheTraceIDOfTheContext(t *testing.T) {
	var b bytes.Buffer
	l := New(&b, slog.LevelDebug)
	ctx := WithTraceID(t.Context(), "0af7651916cd43dd8448eb211c80319c")
	l.Debug(ctx, "detail")
	l.Log(ctx, events.InternalError(dberr.Sprintf("4bf92f3577b34da6a3ce929d0e0e4736"), dberr.Sprintf("GetServerInfo"), dberr.Sprintf("defect")))
	lines := decodeLines(t, b.Bytes())
	if lines[0]["trace_id"] != "0af7651916cd43dd8448eb211c80319c" {
		t.Errorf("debug line = %v, want the trace ID of the context", lines[0])
	}
	if lines[1]["trace_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" || strings.Count(b.String(), "trace_id") != 2 {
		t.Errorf("lines = %q, want one trace_id on each line, from the record when it has one", b.String())
	}
	if m, ok := TraceIDMsg(ctx); !ok || m.String() != "0af7651916cd43dd8448eb211c80319c" {
		t.Errorf("TraceIDMsg(valid) = (%q, %v), want valid trace ID", m.String(), ok)
	}
	for _, bad := range []string{"", "abc", strings.Repeat("0", 32), strings.ToUpper("0af7651916cd43dd8448eb211c80319c")} {
		if _, ok := TraceIDMsg(WithTraceID(t.Context(), bad)); ok {
			t.Errorf("TraceIDMsg(%q) succeeded, want false", bad)
		}
	}
}

// The trace ID that a line gets goes into the line alone: the attributes of
// the caller keep their array, also when it has room past their length.
func TestTheTraceIDOfALineLeavesTheAttributesOfTheCaller(t *testing.T) {
	var b bytes.Buffer
	l := New(&b, slog.LevelDebug)
	attrs := make([]slog.Attr, 1, 2)
	attrs[0] = slog.Int("n", 1)
	l.Debug(WithTraceID(t.Context(), "abc"), "detail", attrs...)
	if spare := attrs[:2][1]; !spare.Equal(slog.Attr{}) {
		t.Errorf("the array of the attributes of the caller holds %v past their length", spare)
	}
	if !strings.Contains(b.String(), `"trace_id":"abc"`) {
		t.Errorf("wrote %q, want the trace ID", b.String())
	}
}

func TestTraceID(t *testing.T) {
	if _, ok := TraceID(t.Context()); ok {
		t.Error("a new context has a trace ID")
	}
	if id, ok := TraceID(WithTraceID(t.Context(), "abc")); !ok || id != "abc" {
		t.Errorf("TraceID = %q, %v, want abc", id, ok)
	}
}

// TestNoLineFollowsTheLastLine checks that the logger drops each line after
// its last line, also an audit line, and that a dropped audit line does not
// stop the process.
func TestNoLineFollowsTheLastLine(t *testing.T) {
	var b bytes.Buffer
	l := New(&b, slog.LevelDebug)
	l.exit = func(code int) { t.Errorf("exit(%d) after the last line", code) }
	if !l.LogLast(t.Context(), events.DataCorrupted(dberr.Sprintf("read a block: checksum"))) {
		t.Fatal("LogLast did not write the last line")
	}
	l.Log(t.Context(), events.ServerStarted(dberr.Sprintf("0.0.0"), dberr.Sprintf("127.0.0.1:1"), nil))
	l.Debug(t.Context(), "detail")
	l.Log(t.Context(), events.Audit(dberr.Sprintf("CREATE ROLE r"), nil, nil, nil, nil, dberr.Sprintf("0af7651916cd43dd8448eb211c80319c"), nil, nil, nil, nil, nil, nil, nil))
	if l.LogLast(t.Context(), events.WriteFailed(dberr.Sprintf("sync"))) {
		t.Error("a second LogLast wrote a line")
	}
	lines := decodeLines(t, b.Bytes())
	if len(lines) != 1 || lines[0]["event"] != "data_corrupted" {
		t.Errorf("lines = %v, want only the last line of data_corrupted", lines)
	}
	if got := l.WriteFailures(); got != 0 {
		t.Errorf("WriteFailures = %d after dropped lines, want 0", got)
	}
}

// TestNoLineFollowsAFailedAuditLine checks that the line of
// audit_write_failed is the last line of the log. The exit function writes a
// line, as another goroutine does until the exit ends the process.
func TestNoLineFollowsAFailedAuditLine(t *testing.T) {
	var w failAuditWriter
	l := New(&w, slog.LevelInfo)
	var codes []int
	l.exit = func(c int) {
		codes = append(codes, c)
		l.Log(t.Context(), events.ServerStopping())
	}
	l.Log(t.Context(), events.Audit(dberr.Sprintf("CREATE ROLE r"), nil, nil, nil, nil, dberr.Sprintf("0af7651916cd43dd8448eb211c80319c"), nil, nil, nil, nil, nil, nil, nil))
	lines := decodeLines(t, w.b.Bytes())
	if len(lines) != 1 || lines[0]["event"] != "audit_write_failed" {
		t.Errorf("lines = %v, want only the line of audit_write_failed", lines)
	}
	if len(codes) != 1 || codes[0] != 1 {
		t.Errorf("exit codes = %v, want [1]", codes)
	}
}
