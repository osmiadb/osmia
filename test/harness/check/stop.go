package check

import (
	"bufio"
	"bytes"
	"encoding/json/v2"
	"fmt"

	"github.com/osmiadb/osmia/test/harness/check/checkcore"
	"github.com/osmiadb/osmia/test/harness/check/diskfullcheck"
	"github.com/osmiadb/osmia/test/harness/history"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/events"
	"github.com/osmiadb/osmia/internal/gen/defs/serverexitcodes"
)

// Stop is the record of how the DB ended in one run.
type Stop struct {
	// Want is the event that the table of the cases where the DB stops gives
	// for the faults that the run injected. It is empty when the run
	// injected no fault after which the DB stops.
	Want string `json:"want,omitempty"`
	// Terminated says that the harness sent SIGTERM after the DB answered
	// every request of its life, while the process of the DB still ran, and
	// that the fault of Want can land in the stop that SIGTERM begins. That
	// stop writes the line of server_stopping first, and the DB then stops
	// by itself when the fault lands in it.
	Terminated bool `json:"terminated,omitempty"`
	// Stopped says that the DB stopped by itself.
	Stopped bool `json:"stopped"`
	// Killed says that the harness ended the process with SIGKILL. A kill
	// is not a stop.
	Killed bool `json:"killed,omitempty"`
	// ExitCode is the exit code of the process. It has a meaning only when
	// Stopped is true and the DB ran in its own process.
	ExitCode int `json:"exit_code,omitzero"`
	// Lines are the log lines of the process, in order.
	Lines []LogLine `json:"lines,omitempty"`
	// Cause says what the harness saw when the DB stopped.
	Cause string `json:"cause,omitempty"`
}

// LogLine is one log line of the process.
type LogLine struct {
	Level string `json:"level"`
	Event string `json:"event,omitempty"`
	// Text is the whole line.
	Text string `json:"text"`
}

// ParseLogLines reads the log lines that the process wrote to its stdout.
// Each line is one JSON object. It fails on a line that is not one.
func ParseLogLines(out []byte) ([]LogLine, error) {
	var lines []LogLine
	s := bufio.NewScanner(bytes.NewReader(out))
	s.Buffer(nil, 64<<20)
	for n := 1; s.Scan(); n++ {
		if len(bytes.TrimSpace(s.Bytes())) == 0 {
			continue
		}
		var l struct {
			Level string `json:"level"`
			Event string `json:"event"`
		}
		if err := json.Unmarshal(s.Bytes(), &l); err != nil {
			return nil, fmt.Errorf("log line %d is not a JSON object with a string level and a string event: %w", n, err)
		}
		lines = append(lines, LogLine{Level: l.Level, Event: l.Event, Text: s.Text()})
	}
	if err := s.Err(); err != nil {
		return nil, fmt.Errorf("read the log lines: %w", err)
	}
	return lines, nil
}

// The events of the cases where the DB stops, and the events of a stop that
// SIGTERM asks for.
// StopEvents maps each event of a case where the DB stops by itself to the
// exit code required for that stop.
var (
	StopEvents = map[string]int{
		events.DataCorrupted(dberr.Msg{}).Event():          serverexitcodes.Code1.Code(),
		events.WriteFailed(dberr.Msg{}).Event():            serverexitcodes.Code1.Code(),
		events.BugDetected(dberr.Msg{}).Event():            serverexitcodes.Code1.Code(),
		events.AuditWriteFailed().Event():                  serverexitcodes.Code1.Code(),
		events.BackupSuperseded(dberr.Msg{}, 0, 0).Event(): serverexitcodes.Code3.Code(),
	}
	asked = []string{events.ServerStopping().Event(), events.ServerStopped().Event()}
)

// CheckStop checks EL-3 on the record s of a stop. When the run injected a
// fault after which the DB stops, the DB stopped by itself with the exit code
// 1, and its last log line, which is its only error line, has the event of
// the case. It wrote no line of a stop that SIGTERM asks for, except one
// line of server_stopping of a stop that SIGTERM began before the fault
// landed (Terminated). When the run injected no such fault, the DB did not stop by
// itself. A stop that the design does not define is a violation of no single
// invariant.
//
// A stop after the storage engine of the test-only build found a violation
// of one of its invariants is a violation of that invariant: the line of
// bug_detected, or the cause of a stop in the process, names it.
func CheckStop(s Stop, windows []history.DiskSpaceWindow) []history.Violation {
	var f checkcore.Findings
	diskfullcheck.ValidateWindows(windows, &f)
	vs := f.Violations()
	if inv, text := engineStop(s); inv != "" {
		return append(vs, history.Violation{Check: history.CheckNameEngine, Invariant: inv, Message: fmt.Sprintf("the storage engine found a violation of %s, and the DB stopped: %s", inv, text)})
	}
	el3 := func(format string, args ...any) []history.Violation {
		return append(vs, history.Violation{Check: history.CheckNameStop, Invariant: "EL-3", Message: fmt.Sprintf(format, args...)})
	}
	if s.Want == "" {
		if s.Stopped {
			return append(vs, history.Violation{Check: history.CheckNameStop, Message: fmt.Sprintf("the DB stopped by itself, and the run injected no fault after which the DB stops: %s", s.Cause)})
		}
		return vs
	}
	wantExit, ok := StopEvents[s.Want]
	if !ok {
		return el3("the run expects a stop with the event %q, which is not the event of a case where the DB stops", s.Want)
	}
	if !s.Stopped {
		return el3("the DB did not stop after a fault of the case of %s", s.Want)
	}
	if s.ExitCode != wantExit {
		return el3("the DB stopped after a fault of the case of %s with the exit code %d, want %d", s.Want, s.ExitCode, wantExit)
	}
	var errorLines []LogLine
	stopping := 0
	for _, l := range s.Lines {
		if l.Level == "error" {
			errorLines = append(errorLines, l)
		}
		if l.Event == events.ServerStopping().Event() {
			stopping++
		}
		for _, a := range asked {
			switch {
			case l.Event != a:
			case !s.Terminated:
				return el3("the DB stopped by itself after a fault of the case of %s, and wrote the line of %s, which only a stop that SIGTERM asks for writes", s.Want, a)
			case a != events.ServerStopping().Event():
				return el3("the DB stopped by itself after a fault of the case of %s in the stop that SIGTERM began, and wrote the line of %s, which only the end of a stop that SIGTERM asks for writes", s.Want, a)
			case stopping > 1:
				return el3("the DB stopped by itself after a fault of the case of %s in the stop that SIGTERM began, and wrote %d lines of %s, want at most 1", s.Want, stopping, a)
			}
		}
	}
	if len(errorLines) != 1 || errorLines[0].Event != s.Want {
		return el3("the DB stopped after a fault of the case of %s, and wrote %d error lines, want 1 line of %s: %q", s.Want, len(errorLines), s.Want, errorLines)
	}
	if last := s.Lines[len(s.Lines)-1]; last.Text != errorLines[0].Text {
		return el3("the last log line of the DB is %s, want the line of %s", last.Text, s.Want)
	}
	return vs
}

// engineStop returns the invariant of the storage engine whose violation
// stopped the DB of s, and the text that names it. It returns "" when the
// DB did not stop for such a violation.
func engineStop(s Stop) (invariant, text string) {
	if !s.Stopped {
		return "", ""
	}
	if m := engineInvariant.FindStringSubmatch(s.Cause); m != nil {
		return m[1], s.Cause
	}
	for _, l := range s.Lines {
		if l.Event != events.BugDetected(dberr.Msg{}).Event() {
			continue
		}
		if m := engineInvariant.FindStringSubmatch(l.Text); m != nil {
			return m[1], l.Text
		}
	}
	return "", ""
}
