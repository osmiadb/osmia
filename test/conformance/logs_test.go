package conformance

import (
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/serverflags"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
)

// The tests in this file check the shape and the levels of the log lines.

// logEvent is what the events definition gives for one event.
type logEvent struct {
	level   string
	message string
	// required and optional are the keys of the fields of the event. A line
	// of the event has every required key, and can have the optional ones.
	required []string
	optional []string
	// kinds holds the kind of the value of each field.
	kinds map[string]slog.Kind
}

// definedEvents returns the events of the events definition, by name. Each
// event is built twice: once with every optional field left out, and once
// with every optional field.
func definedEvents(t *testing.T) map[string]logEvent {
	t.Helper()
	funcs := []any{
		events.ServerStarted,
		events.ServerStopping,
		events.ServerStopped,
		events.StartupFailed,
		events.InMemoryMode,
		events.AdminTokenCreated,
		events.DataCorrupted,
		events.WriteFailed,
		events.WriteStalled,
		events.BugDetected,
		events.AuditWriteFailed,
		events.InternalError,
		events.DiskSpaceLow,
		events.DiskSpaceRecovered,
		events.WritesRejected,
		events.WritesResumed,
		events.BackupFailing,
		events.BackupRecovered,
		events.BackupDestinationInUse,
		events.BackupHistoryConflict,
		events.BackupSuperseded,
		events.BackupDestinationMissing,
		events.BackupDestinationChanged,
		events.BackupClosedWithDifferentRetention,
		events.BackupUnrestorableStarted,
		events.BackupUnrestorableRecovered,
		events.BackupBehindAtStop,
		events.JwksFetchFailing,
		events.JwksFetchRecovered,
		events.LeaderChanged,
		events.ShardMoved,
		events.ShardSplit,
		events.MemberAdded,
		events.MemberRemoved,
		events.NodeUnreachable,
		events.NodeReachable,
		events.StateDiverged,
		events.UpgradeFinalized,
		events.JobStateChanged,
		events.JobFailed,
		events.OutboxEventDiscarded,
		events.TableTtlRowSkipped,
		events.Audit,
	}
	var pairs [][2]events.Record
	for _, f := range funcs {
		pairs = append(pairs, [2]events.Record{callEvent(f, false), callEvent(f, true)})
	}
	keys := func(r events.Record) []string {
		var ks []string
		for _, a := range r.Fields() {
			ks = append(ks, a.Key)
		}
		return ks
	}
	defined := map[string]logEvent{}
	for _, p := range pairs {
		least, most := p[0], p[1]
		if _, dup := defined[least.Event()]; dup {
			t.Fatalf("the event %s is in the list twice", least.Event())
		}
		e := logEvent{level: strings.ToLower(least.Level().String()), message: least.Message(), required: keys(least), kinds: map[string]slog.Kind{}}
		for _, a := range most.Fields() {
			e.kinds[a.Key] = a.Value.Kind()
			if !slices.Contains(e.required, a.Key) {
				e.optional = append(e.optional, a.Key)
			}
		}
		defined[least.Event()] = e
	}
	return defined
}

// callEvent calls the function f of an event with the zero value of each
// parameter. An optional field has a pointer parameter, which is nil unless
// optional is true. The arguments are built by their types, so that the test
// needs no package other than the events.
func callEvent(f any, optional bool) events.Record {
	v := reflect.ValueOf(f)
	args := make([]reflect.Value, v.Type().NumIn())
	for i := range args {
		in := v.Type().In(i)
		args[i] = reflect.Zero(in)
		if optional && in.Kind() == reflect.Pointer {
			args[i] = reflect.New(in.Elem())
		}
	}
	return v.Call(args)[0].Interface().(events.Record)
}

// logKeys are the keys that every log line can have, in addition to the
// fields of its event.
var logKeys = []string{"time", "level", "event", "message", "category", "trace_id"}

// logLevels are the levels of the log lines.
var logLevels = []string{"debug", "info", "warn", "error"}

// fieldName is the form of the name of every field of a log line.
var fieldName = regexp.MustCompile(`^[a-z_]+$`)

// traceIDForm is the form of a trace ID.
var traceIDForm = regexp.MustCompile(`^[0-9a-f]{32}$`)

// checkLogLine checks the shape of one log line against the events
// definition. It reports each problem as an error of t.
func checkLogLine(t *testing.T, defined map[string]logEvent, l outputLine) {
	t.Helper()
	if l.fields == nil {
		t.Errorf("the log line %q is not one JSON object", l.text)
		return
	}
	tm, _ := l.fields["time"].(string)
	if parsed, err := time.Parse(time.RFC3339Nano, tm); err != nil || !strings.HasSuffix(tm, "Z") || parsed.Location() != time.UTC {
		t.Errorf("the log line %q has the time %q, want RFC 3339 in UTC", l.text, tm)
	}
	level, _ := l.fields["level"].(string)
	if !slices.Contains(logLevels, level) {
		t.Errorf("the log line %q has the level %q, want one of %v", l.text, level, logLevels)
	}
	if msg, ok := l.fields["message"].(string); !ok || msg == "" {
		t.Errorf("the log line %q has no message", l.text)
	}
	for k := range l.fields {
		if !fieldName.MatchString(k) {
			t.Errorf("the log line %q has the key %q, which is not lowercase letters and _", l.text, k)
		}
	}
	name, hasEvent := l.fields["event"].(string)
	if !hasEvent {
		if level != "debug" {
			t.Errorf("the log line %q at the level %s has no event", l.text, level)
		}
		return
	}
	e, ok := defined[name]
	if !ok {
		t.Errorf("the log line %q has the event %q, which is not in the events definition", l.text, name)
		return
	}
	if level != e.level || l.fields["message"] != e.message {
		t.Errorf("the log line %q has the level %q and the message %q, want %q and %q", l.text, level, l.fields["message"], e.level, e.message)
	}
	if _, ok := l.fields["category"]; ok != (name == "audit") {
		t.Errorf("the log line %q of the event %s has the key category: %v", l.text, name, ok)
	}
	for _, k := range e.required {
		if _, ok := l.fields[k]; !ok {
			t.Errorf("the log line %q has no field %s of the event %s", l.text, k, name)
		}
	}
	for k := range l.fields {
		if !slices.Contains(logKeys, k) && !slices.Contains(e.required, k) && !slices.Contains(e.optional, k) {
			t.Errorf("the log line %q has the field %s, which the event %s does not have", l.text, k, name)
		}
	}
	if _, ok := l.fields["trace_id"]; ok && !slices.Contains(e.required, "trace_id") {
		t.Errorf("the log line %q of the event %s, which is not about a request, has trace_id", l.text, name)
	}
}

// awaitLogLines returns the log lines of p that match, once n of them match.
// It fails the test when p exits and fewer than n of its log lines match.
func awaitLogLines(t *testing.T, p *process, n int, match func(outputLine) bool) []outputLine {
	t.Helper()
	var got []outputLine
	p.await(t, fmt.Sprintf("%d matching log lines", n), func(lines []outputLine) bool {
		got = nil
		for _, l := range lines {
			if match(l) {
				got = append(got, l)
			}
		}
		return len(got) >= n
	})
	return got
}

// eventLine reports whether l is a line of the event name.
func eventLine(name string) func(outputLine) bool {
	return func(l outputLine) bool { return l.fields["event"] == name }
}

func TestLogLinesHaveTheShapeOfTheEventsDefinition(t *testing.T) {
	parallel(t)
	defined := definedEvents(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo only"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration, "--log-level", "debug")
			cl := newClient(t, s, c.entryPoint)
			cl.getServerInfo(t)
			cl.getServerInfo(t)
			if code := s.stop(t); code != 0 {
				t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
			}
			lines := s.p.logLines()
			if len(lines) == 0 {
				t.Fatal("osmia wrote no log line to stdout")
			}
			for _, l := range lines {
				checkLogLine(t, defined, l)
			}
			if got := s.p.stderrLines(); len(got) != 0 {
				t.Errorf("osmia wrote %q to stderr, want the log only on stdout", got)
			}
		},
	})
}

func TestLogMessageIsFixedForEachEvent(t *testing.T) {
	parallel(t)
	admission.AdmitWeight(t, 2*serverWeight(false))
	first := startServer(t)
	// A server at the level warn writes no line of server_started. It writes
	// the line of in_memory_mode when it has started.
	second := &osmiaServer{p: startOsmia(t, []string{"--in-memory", "--listen", listenAnyPort, "--log-level", "warn"}, nil)}
	second.p.await(t, "the log line of in_memory_mode", func(lines []outputLine) bool {
		return slices.ContainsFunc(lines, eventLine("in_memory_mode"))
	})
	for _, s := range []*osmiaServer{first, second} {
		if code := s.stop(t); code != 0 {
			t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
		}
	}
	messages := map[string]string{}
	for _, s := range []*osmiaServer{first, second} {
		for _, l := range s.p.logLines() {
			name, ok := l.fields["event"].(string)
			if !ok {
				continue
			}
			msg, _ := l.fields["message"].(string)
			if prev, ok := messages[name]; ok && prev != msg {
				t.Errorf("two lines of the event %s have the messages %q and %q", name, prev, msg)
			}
			messages[name] = msg
			for k, v := range l.fields {
				if str, ok := v.(string); ok && !slices.Contains(logKeys, k) && str != "" && strings.Contains(msg, str) {
					t.Errorf("the message %q of the event %s has the value %q of the field %s", msg, name, str, k)
				}
			}
		}
	}
	if _, ok := messages["in_memory_mode"]; !ok {
		t.Errorf("no line of in_memory_mode in two servers: %v", messages)
	}
}

func TestLogLevelsOfStartAndStop(t *testing.T) {
	parallel(t)
	s := startServer(t)
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
	want := map[string]string{"server_started": "info", "server_stopping": "info", "server_stopped": "info", "in_memory_mode": "warn"}
	got := map[string]string{}
	for _, l := range s.p.logLines() {
		if name, ok := l.fields["event"].(string); ok {
			got[name], _ = l.fields["level"].(string)
		}
	}
	for name, level := range want {
		if got[name] != level {
			t.Errorf("the event %s has the level %q, want %q", name, got[name], level)
		}
	}
}

func TestLogHasNoDebugLinesByDefault(t *testing.T) {
	parallel(t)
	debugLine := func(l outputLine) bool { return l.fields["level"] == "debug" }
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo only"),
		run: func(t *testing.T, c combination) {
			quiet := startIn(t, c.configuration)
			newClient(t, quiet, c.entryPoint).getServerInfo(t)
			if code := quiet.stop(t); code != 0 {
				t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
			}
			if got := slices.DeleteFunc(quiet.p.logLines(), func(l outputLine) bool { return !debugLine(l) }); len(got) != 0 {
				t.Errorf("osmia wrote debug lines with the default level: %q", got)
			}

			verbose := startIn(t, c.configuration, "--log-level", "debug")
			newClient(t, verbose, c.entryPoint).getServerInfo(t)
			awaitLogLines(t, verbose.p, 1, debugLine)
		},
	})
}

func TestStartupLineHasTheEffectiveSettings(t *testing.T) {
	parallel(t)
	// Each setting comes from a different source: --in-memory and --config
	// from the flags, --listen from the environment, and --log-level from the
	// configuration file.
	file := filepath.Join(t.TempDir(), "osmia.toml")
	if err := os.WriteFile(file, []byte("log-level = \"debug\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	s := awaitServer(t, startOsmia(t, []string{"--in-memory", "--config", file}, []string{"OSMIA_LISTEN=" + listenAnyPort}))
	lines := awaitLogLines(t, s.p, 1, eventLine("server_started"))
	settings, ok := lines[0].fields["settings"].(map[string]any)
	if !ok {
		t.Fatalf("the line of server_started has no object settings: %q", lines[0].text)
	}
	want := map[string]any{"config": file, "listen": listenAnyPort, "in_memory": true, "log_level": "debug"}
	for k, v := range want {
		if settings[k] != v {
			t.Errorf("settings has %s = %v, want %v", k, settings[k], v)
		}
	}
	var keys []string
	for _, f := range serverflags.All() {
		if f == serverflags.AdminToken {
			continue
		}
		keys = append(keys, strings.ReplaceAll(strings.TrimPrefix(f.Name(), "--"), "-", "_"))
	}
	if got := slices.Sorted(maps.Keys(settings)); !slices.Equal(got, slices.Sorted(slices.Values(keys))) {
		t.Errorf("settings has the keys %v, want the flags without the secret %v", got, keys)
	}
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
}

func TestStartupFailedHasTheErrorAtTheLevelError(t *testing.T) {
	parallel(t)
	p := startOsmia(t, []string{badFlag}, nil)
	if code := p.wait(t); code != 3 {
		t.Fatalf("osmia exited with %d, want 3", code)
	}
	lines := slices.DeleteFunc(p.logLines(), func(l outputLine) bool { return !eventLine("startup_failed")(l) })
	if len(lines) != 1 {
		t.Fatalf("osmia wrote %d lines of startup_failed, want 1: %q", len(lines), p.logLines())
	}
	checkLogLine(t, definedEvents(t), lines[0])
	msg, _ := lines[0].fields["error"].(string)
	if msg == "" || msg[:1] != strings.ToLower(msg[:1]) || strings.HasSuffix(msg, ".") {
		t.Errorf("startup_failed has the error %q, want a message that starts with a lowercase letter and has no period at the end", msg)
	}
}

func TestEventFieldNamesFollowTheRules(t *testing.T) {
	parallel(t)
	for name, e := range definedEvents(t) {
		for _, k := range slices.Concat(e.required, e.optional) {
			if !fieldName.MatchString(k) {
				t.Errorf("the event %s has the field %q, which is not lowercase letters and _", name, k)
			}
		}
	}
	// An unsigned integer field is a size or a duration with its unit, a
	// dimensionless count, or a number that identifies a version, a level, an
	// epoch, or a history number.
	unitSuffix := regexp.MustCompile(`_(bytes|seconds)$`)
	countField := regexp.MustCompile(`(^count$|_count$)`)
	identifier := regexp.MustCompile(`(^epoch$|_(version|level|number|history)$)`)
	for name, e := range definedEvents(t) {
		for k, kind := range e.kinds {
			if kind == slog.KindUint64 && !unitSuffix.MatchString(k) && !countField.MatchString(k) && !identifier.MatchString(k) {
				t.Errorf("the number field %s of the event %s has no unit in its name", k, name)
			}
		}
	}
}

func TestDropTableCascadeEmitsJobStateChangedKilled(t *testing.T) {
	parallel(t)
	defined := definedEvents(t)
	s := startIn(t, configInMemory, "--log-level", "info")
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, sqlStep("CREATE TABLE drop_log_t (id INT64, v INT64, PRIMARY KEY (id))"))
	if got := cl.control(t, &osmiav1.ControlRequest{Sql: "PAUSE BACKGROUND"}); got.code != 0 {
		t.Fatalf("PAUSE BACKGROUND: %+v", got)
	}
	sj, err := cl.db.StartJob(t.Context(), &osmiav1.StartJobRequest{
		Sql: "START JOB UPDATE drop_log_t SET v = 1",
	})
	if err != nil {
		t.Fatalf("StartJob: %v", err)
	}
	jobID := sj.GetJobId()
	cl.execDDL(t, sqlStep("DROP TABLE drop_log_t CASCADE"))

	runningLines := awaitLogLines(t, s.p, 1, func(l outputLine) bool {
		return l.fields["event"] == "job_state_changed" &&
			l.fields["job_id"] == jobID &&
			l.fields["kind"] == "DML" &&
			l.fields["state"] == "RUNNING"
	})
	checkLogLine(t, defined, runningLines[0])
	killedLines := awaitLogLines(t, s.p, 1, func(l outputLine) bool {
		return l.fields["event"] == "job_state_changed" &&
			l.fields["job_id"] == jobID &&
			l.fields["kind"] == "DML" &&
			l.fields["state"] == "KILLED"
	})
	checkLogLine(t, defined, killedLines[0])
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
}
