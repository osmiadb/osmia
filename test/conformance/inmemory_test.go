package conformance

import (
	"context"
	"encoding/json/v2"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

// realClock reads wall-clock time from the operating system.
type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

// osClock is the clock of the operating system. The tests compare the
// virtual clock of the server with it.
var osClock realClock

// quickLifetime is the time in which a server with --in-memory starts and
// stops.
const quickLifetime = 5 * time.Second

// A server with --in-memory starts and stops in a short time. It writes one
// warn line, which says that it does not persist data, and it writes no file.
func TestInMemoryStartsQuicklyWarnsAndWritesNoFiles(t *testing.T) {
	parallel(t)
	start := time.Now()
	s := startServer(t)
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
	if took := time.Since(start); took > quickLifetime {
		t.Errorf("osmia took %s to start and stop, want at most %s", took, quickLifetime)
	}

	lines := s.p.logLines()
	var warns []outputLine
	for _, l := range lines {
		if l.fields["level"] == "warn" {
			warns = append(warns, l)
		}
	}
	if len(warns) != 1 || warns[0].fields["event"] != "in_memory_mode" {
		t.Errorf("the warn lines are %q, want one line of in_memory_mode", warns)
	}
	started := slices.IndexFunc(lines, func(l outputLine) bool { return l.fields["event"] == "server_started" })
	warned := slices.IndexFunc(lines, func(l outputLine) bool { return l.fields["event"] == "in_memory_mode" })
	if warned < 0 || started < 0 || warned > started {
		t.Errorf("in_memory_mode is not written before server_started: %q", lines)
	}

	files, err := os.ReadDir(s.p.dir)
	if err != nil {
		t.Fatalf("read the working directory of osmia: %v", err)
	}
	if len(files) != 0 {
		t.Errorf("osmia left files in its working directory: %v", files)
	}
}

// A server with --in-memory does not start with a setting that needs data
// that persists.
func TestInMemoryRefusesSettingsThatPersist(t *testing.T) {
	parallel(t)
	for flag, value := range map[string]string{
		"--backup-url":  "s3://bucket/path",
		"--raft-listen": "127.0.0.1:7601",
	} {
		t.Run(flag, func(t *testing.T) {
			p := startOsmia(t, []string{"--in-memory", "--listen", listenAnyPort, flag + "=" + value}, nil)
			if code := p.wait(t); code != 3 {
				t.Errorf("osmia exited with %d, want 3", code)
			}
			lines := p.logLines()
			if !slices.ContainsFunc(lines, func(l outputLine) bool { return l.fields["event"] == "startup_failed" }) {
				t.Errorf("no log line of startup_failed: %q", lines)
			}
			if slices.ContainsFunc(lines, func(l outputLine) bool { return l.fields["event"] == "server_started" }) {
				t.Errorf("osmia wrote server_started: %q", lines)
			}
			files, err := os.ReadDir(p.dir)
			if err != nil {
				t.Fatalf("read the working directory of osmia: %v", err)
			}
			if len(files) != 0 {
				t.Errorf("osmia left files in its working directory: %v", files)
			}
		})
	}
}

// advance calls AdvanceClock with delta, and returns the time that the
// response gives. It fails the test when the call fails. It calls the
// client directly, because the time differs from call to call.
func advance(t *testing.T, c *client, delta time.Duration) time.Time {
	t.Helper()
	res, err := c.test.AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(delta)})
	if err != nil {
		t.Fatalf("AdvanceClock(%s): %v", delta, err)
	}
	if err := res.GetNow().CheckValid(); err != nil {
		t.Fatalf("AdvanceClock(%s) returned a time that is not valid: %v", delta, err)
	}
	return res.GetNow().AsTime()
}

// checkClock calls AdvanceClock with delta, and checks that the response
// gives the time of the operating system plus total. total includes delta.
func checkClock(t *testing.T, c *client, delta, total time.Duration) time.Time {
	t.Helper()
	before := time.Now()
	now := advance(t, c, delta)
	after := time.Now()
	if now.Before(before.Add(total)) || now.After(after.Add(total)) {
		t.Errorf("AdvanceClock(%s).now = %s, want between %s and %s", delta, now, before.Add(total), after.Add(total))
	}
	return now
}

// pause waits for d of real time.
func pause(t *testing.T, d time.Duration) {
	t.Helper()
	//testcheck:allow the server runs outside the test, so the test waits on real time
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	<-ctx.Done()
	if t.Context().Err() != nil {
		t.Fatalf("the test ended while it waited: %v", t.Context().Err())
	}
}

// The virtual clock starts at the time of the operating system. It moves
// with real time, and AdvanceClock moves it forward.
func TestAdvanceClockMovesTheVirtualClock(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: InMemoryOnly("TestService.AdvanceClock is served only with --in-memory"),
		send:   NoTransactions("calls AdvanceClock only"),
		run: func(t *testing.T, c combination) {
			cl := newClient(t, startIn(t, c.configuration), c.entryPoint)
			first := checkClock(t, cl, time.Nanosecond, time.Nanosecond)
			const wait = 100 * time.Millisecond
			pause(t, wait)
			second := checkClock(t, cl, time.Hour, time.Hour+time.Nanosecond)
			if got := second.Sub(first); got < time.Hour+wait {
				t.Errorf("the virtual clock moved by %s between two calls, want at least %s", got, time.Hour+wait)
			}
			checkClock(t, cl, 24*time.Hour, 25*time.Hour+time.Nanosecond)
		},
	})
}

// years200 is a delta that the virtual clock can advance by once, but not
// twice.
const years200 = 200 * 365 * 24 * time.Hour

// refuseDeltas starts a server, advances its clock by years200, and checks
// that AdvanceClock fails with INVALID_VALUE for each request of refused.
// Then it checks that the clock did not move.
func refuseDeltas(t *testing.T, c combination, refused map[string]*osmiav1.AdvanceClockRequest) {
	t.Helper()
	cl := newClient(t, startIn(t, c.configuration), c.entryPoint)
	checkClock(t, cl, years200, years200)
	for _, name := range slices.Sorted(maps.Keys(refused)) {
		res, err := cl.test.AdvanceClock(t.Context(), refused[name])
		got := record(t, "AdvanceClock", res, err)
		if got.code != connect.CodeInvalidArgument || got.reason != "INVALID_VALUE" || len(got.metadata) != 0 {
			t.Errorf("AdvanceClock with %s = %+v, want INVALID_ARGUMENT with INVALID_VALUE and no metadata", name, got)
		}
	}
	checkClock(t, cl, time.Nanosecond, years200+time.Nanosecond)
}

// AdvanceClock fails with INVALID_VALUE when delta is 0 or less, or when the
// clock cannot advance that far. The clock does not move, so it cannot move
// back.
func TestAdvanceClockRefusesDeltasThatAreNotPositive(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: InMemoryOnly("TestService.AdvanceClock is served only with --in-memory"),
		send:   NoTransactions("calls AdvanceClock only"),
		run: func(t *testing.T, c combination) {
			refuseDeltas(t, c, map[string]*osmiav1.AdvanceClockRequest{
				"no delta":                    {},
				"zero":                        {Delta: durationpb.New(0)},
				"negative":                    {Delta: durationpb.New(-time.Hour)},
				"negative nanos":              {Delta: &durationpb.Duration{Nanos: -1}},
				"past the limit of the clock": {Delta: durationpb.New(years200)},
				"past time.Duration":          {Delta: &durationpb.Duration{Seconds: 10_000 * 365 * 24 * 3600}},
			})
		},
	})
}

// AdvanceClock fails with INVALID_VALUE when delta is not a valid
// google.protobuf.Duration. Only gRPC can send such a value: the JSON form of
// Duration cannot express it.
func TestAdvanceClockRefusesDeltasThatAreNotDurations(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  GRPCOnly("Protobuf JSON cannot encode invalid Duration values"),
		config: InMemoryOnly("TestService.AdvanceClock is served only with --in-memory"),
		send:   NoTransactions("calls AdvanceClock only"),
		run: func(t *testing.T, c combination) {
			refuseDeltas(t, c, map[string]*osmiav1.AdvanceClockRequest{
				"mixed signs":         {Delta: &durationpb.Duration{Seconds: 1, Nanos: -1}},
				"nanos out of range":  {Delta: &durationpb.Duration{Seconds: 1, Nanos: 1_000_000_000}},
				"seconds over 10000y": {Delta: &durationpb.Duration{Seconds: 315_576_000_001}},
			})
		},
	})
}

// TestService has no RPC that sets the virtual clock or moves it back. The
// server answers a call of such an RPC with UNIMPLEMENTED.
func TestServiceHasNoRPCThatSetsOrMovesBackTheClock(t *testing.T) {
	parallel(t)
	s := startServer(t)
	for _, name := range []string{"SetClock", "SetTime", "ResetClock", "RewindClock", "MoveClockBack"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost,
			s.baseURL()+"/osmia.v1.TestService/"+name, strings.NewReader("{}"))
		if err != nil {
			t.Fatalf("make the request of %s: %v", name, err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("call %s: %v", name, err)
		}
		var body struct {
			Code string `json:"code"`
		}
		decodeErr := json.UnmarshalRead(resp.Body, &body)
		if err := resp.Body.Close(); err != nil {
			t.Fatalf("close the response of %s: %v", name, err)
		}
		if decodeErr != nil {
			t.Fatalf("decode the response of %s: %v", name, decodeErr)
		}
		if resp.StatusCode != http.StatusNotImplemented || body.Code != "unimplemented" {
			t.Errorf("TestService/%s answered %d with the code %q, want %d with unimplemented", name, resp.StatusCode, body.Code, http.StatusNotImplemented)
		}
	}
}
