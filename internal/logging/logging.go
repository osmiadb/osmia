// Package logging writes the log of the server. The log has one JSON object
// on each line. A line at the level info or higher has an event, and Log is
// the only way to write it.
//
// The line of a stop of the process is the last line of the log. LogLast
// writes it. A stop ends the process only after its line, and the other
// goroutines of the process run until the end. So from the moment LogLast
// begins, the logger writes no other line: a line whose write runs at that
// moment ends before the last line, and the logger drops each later line.
package logging

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
)

// The keys that the logger adds to a line.
const (
	keyEvent    = "event"
	keyCategory = "category"
	keyTraceID  = "trace_id"
)

// auditEvent is the event of an audit line. An audit line has the key
// category with the value auditCategory, and the logger writes it at any
// minimum level.
const (
	auditEvent    = "audit"
	auditCategory = "audit"
)

// Logger writes log lines to one writer.
type Logger struct {
	h   slog.Handler
	now func() time.Time
	// exit ends the process with the code. The logger calls it when it cannot
	// write an audit line.
	exit func(code int)

	writeFailures atomic.Uint64

	// mu orders each line with the last line. A line holds it for reading
	// while the logger writes the line, and LogLast holds it for writing.
	mu sync.RWMutex
	// ended is true after LogLast began. Its lock is mu.
	ended bool
}

// errEnded reports a line that the logger dropped, because it began its last
// line before.
var errEnded = errors.New("the logger began its last line")

// New returns a Logger that writes the lines at the level min or higher to w.
// An audit line is written at any level min.
//
// New makes the process ignore SIGPIPE. Then a write to a closed stdout
// fails and is counted, and does not end the process.
func New(w io.Writer, min slog.Level) *Logger {
	signal.Ignore(syscall.SIGPIPE)
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: min, ReplaceAttr: replace})
	return &Logger{h: h, now: func() time.Time { return (clock.Real{}).WallNow().Time() }, exit: os.Exit}
}

// replace gives the keys time, level, and message the form of a log line.
func replace(groups []string, a slog.Attr) slog.Attr {
	if len(groups) > 0 {
		return a
	}
	switch a.Key {
	case slog.TimeKey:
		return slog.String(slog.TimeKey, a.Value.Time().UTC().Format(time.RFC3339Nano))
	case slog.LevelKey:
		return slog.String(slog.LevelKey, strings.ToLower(a.Value.String()))
	case slog.MessageKey:
		if a.Value.String() == "" {
			return slog.Attr{}
		}
		return slog.String("message", a.Value.String())
	}
	return a
}

// Log writes the line of the record r. When ctx has a trace ID and r has no
// field trace_id, the line gets the trace ID.
//
// An audit line is written at any minimum level. When the logger cannot write
// it, the logger writes the line of audit_write_failed as its last line, and
// ends the process with the exit code 1, because an audit line must not be
// lost. An audit line that the logger drops after its last line does not
// stop the process again: the process already stops with that last line.
func (l *Logger) Log(ctx context.Context, r events.Record) {
	attrs := []slog.Attr{slog.String(keyEvent, r.Event())}
	if r.Event() == auditEvent {
		attrs = append(attrs, slog.String(keyCategory, auditCategory))
	}
	attrs = append(attrs, r.Fields()...)
	if r.Event() != auditEvent {
		l.write(ctx, r.Level(), r.Message(), attrs)
		return
	}
	if err := l.handle(ctx, r.Level(), r.Message(), attrs); err == nil || errors.Is(err, errEnded) {
		return
	}
	l.LogLast(context.WithoutCancel(ctx), events.AuditWriteFailed())
	l.exit(serverexitcodes.Code1.Code())
}

// LogLast writes the line of the record r, which must not be an audit line,
// as the last line of the logger, and reports whether the line was written.
// It waits for the lines whose writes run, and the logger drops each line
// after it. It reports false for a line below the minimum level, and when
// the logger began its last line before. The logger writes no other line
// after LogLast began, also when it reports false.
func (l *Logger) LogLast(ctx context.Context, r events.Record) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ended {
		return false
	}
	l.ended = true
	if !l.h.Enabled(ctx, r.Level()) {
		return false
	}
	attrs := append([]slog.Attr{slog.String(keyEvent, r.Event())}, r.Fields()...)
	return l.emit(ctx, r.Level(), r.Message(), attrs) == nil
}

// Debug writes a line at the level debug. A line at this level has no event.
// When ctx has a trace ID, the line gets it.
func (l *Logger) Debug(ctx context.Context, msg string, attrs ...slog.Attr) {
	l.write(ctx, slog.LevelDebug, msg, attrs)
}

// write writes one line, when its level is enabled.
func (l *Logger) write(ctx context.Context, level slog.Level, msg string, attrs []slog.Attr) {
	if l.h.Enabled(ctx, level) {
		_ = l.handle(ctx, level, msg, attrs) // handle counts a failed write
	}
}

// handle writes one line at any level, unless the logger began its last
// line. Then it drops the line, and returns errEnded. It returns the error of
// a failed write, which emit counted.
func (l *Logger) handle(ctx context.Context, level slog.Level, msg string, attrs []slog.Attr) error {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.ended {
		return errEnded
	}
	return l.emit(ctx, level, msg, attrs)
}

// emit writes one line at any level. It adds the trace ID of ctx when attrs
// has no trace_id. It counts the line when the write fails, and returns the
// error of the write. The caller holds mu.
func (l *Logger) emit(ctx context.Context, level slog.Level, msg string, attrs []slog.Attr) error {
	if id, ok := TraceID(ctx); ok && !hasKey(attrs, keyTraceID) {
		// The caller owns the array of attrs, whose room past its length
		// the append must not write.
		attrs = append(attrs[:len(attrs):len(attrs)], slog.String(keyTraceID, id))
	}
	rec := slog.NewRecord(l.now(), level, msg, 0)
	rec.AddAttrs(attrs...)
	if err := l.h.Handle(ctx, rec); err != nil {
		l.writeFailures.Add(1)
		return err
	}
	return nil
}

// hasKey reports whether attrs has an attribute with the key.
func hasKey(attrs []slog.Attr, key string) bool {
	for _, a := range attrs {
		if a.Key == key {
			return true
		}
	}
	return false
}

// WriteFailures returns the number of lines that the logger could not write.
func (l *Logger) WriteFailures() uint64 {
	return l.writeFailures.Load()
}

type traceIDKey struct{}

// WithTraceID returns a copy of ctx that has the trace ID id.
func WithTraceID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, traceIDKey{}, id)
}

// TraceID returns the trace ID of ctx, and whether ctx has one.
func TraceID(ctx context.Context) (string, bool) {
	id, ok := ctx.Value(traceIDKey{}).(string)
	return id, ok
}

// TraceIDName wraps a validated 32-lowercase-hex-digit non-zero W3C trace ID
// for safe embedding in errors and audit logs.
type TraceIDName struct {
	s string
}

// IdentName returns the trace ID text.
func (t TraceIDName) IdentName() string { return t.s }

// TraceIDMsg returns the trace ID of ctx as a dberr.Msg when ctx holds a valid
// 32-lowercase-hex-digit non-zero W3C trace ID.
func TraceIDMsg(ctx context.Context) (dberr.Msg, bool) {
	id, ok := TraceID(ctx)
	if !ok || !isValidTraceID(id) {
		return dberr.Msg{}, false
	}
	return dberr.Sprintf("%s", dberr.IdentOf(TraceIDName{s: id})), true
}

func isValidTraceID(s string) bool {
	if len(s) != 32 {
		return false
	}
	allZero := true
	for i := range len(s) {
		c := s[i]
		if ('0' <= c && c <= '9') || ('a' <= c && c <= 'f') {
			if c != '0' {
				allZero = false
			}
			continue
		}
		return false
	}
	return !allZero
}
