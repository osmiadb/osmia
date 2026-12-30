package conformance

import (
	"testing"
	"time"
)

// The time of a log line is the time of the operating system, also after
// AdvanceClock has moved the virtual clock.
func TestLogTimeStaysTheOSClockAfterTheVirtualClockMoves(t *testing.T) {
	parallel(t)
	s := startServer(t)
	advance(t, newClient(t, s, entryGRPC), 24*time.Hour)
	before := osClock.WallNow().Time()
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
	after := osClock.WallNow().Time()
	var stopped []outputLine
	for _, l := range s.p.logLines() {
		if e := l.fields["event"]; e == "server_stopping" || e == "server_stopped" {
			stopped = append(stopped, l)
		}
	}
	if len(stopped) != 2 {
		t.Fatalf("osmia wrote %d lines of server_stopping and server_stopped, want 2: %q", len(stopped), s.p.logLines())
	}
	for _, l := range stopped {
		v, _ := l.fields["time"].(string)
		at, err := time.Parse(time.RFC3339Nano, v)
		if err != nil {
			t.Fatalf("the time %q of %s is not RFC 3339: %v", v, l.fields["event"], err)
		}
		if at.Before(before.Truncate(time.Second)) || at.After(after) {
			t.Errorf("the time of %s is %s, want the time of the operating system between %s and %s", l.fields["event"], at, before, after)
		}
	}
}
