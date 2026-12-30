package conformance

import (
	"encoding/json/v2"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/environment/clock"

	"github.com/osmiadb/osmia/internal/testkit/procrunner"
)

// osClock is the clock of the operating system. The tests compare the
// virtual clock of the server with it.
var osClock = clock.Real{}

// quickLifetime is the time in which a server with --in-memory starts and
// stops.
const quickLifetime = 5 * time.Second

// A server with --in-memory starts and stops in a short time. It writes one
// warn line, which says that it does not persist data, and it writes no file.
func TestInMemoryStartsQuicklyWarnsAndWritesNoFiles(t *testing.T) {
	parallel(t)
	// Reserve admission before starting the timer so queue wait time is not
	// counted as server startup and shutdown latency.
	admission.AdmitWeight(t, serverWeight(false))
	start := osClock.MonoNow()
	s := startServer(t)
	if code := s.stop(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0", code)
	}
	if took := osClock.MonoNow().Sub(start); took > quickLifetime {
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
	before := osClock.WallNow().Time()
	now := advance(t, c, delta)
	after := osClock.WallNow().Time()
	if now.Before(before.Add(total)) || now.After(after.Add(total)) {
		t.Errorf("AdvanceClock(%s).now = %s, want between %s and %s", delta, now, before.Add(total), after.Add(total))
	}
	return now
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
			procrunner.WaitWallClockAdvance(t, wait)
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

// clockResponse is a response of TestService that reads the virtual clock.
type clockResponse interface {
	GetNow() *timestamppb.Timestamp
	GetFrozen() bool
}

// clockOf returns the time of the virtual clock that the response res of
// method gives, and whether the clock is frozen. It fails the test when the
// call failed. It does not record the call, because the time differs from
// call to call.
func clockOf(t *testing.T, method string, res clockResponse, err error) (time.Time, bool) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", method, err)
	}
	if err := res.GetNow().CheckValid(); err != nil {
		t.Fatalf("%s returned a time that is not valid: %v", method, err)
	}
	return res.GetNow().AsTime(), res.GetFrozen()
}

// readClock calls GetClock, and checks that the virtual clock reads want,
// and is frozen as frozen.
func readClock(t *testing.T, c *client, want time.Time, frozen bool) {
	t.Helper()
	res, err := c.test.GetClock(t.Context(), &osmiav1.GetClockRequest{})
	if now, f := clockOf(t, "GetClock", res, err); !now.Equal(want) || f != frozen {
		t.Errorf("GetClock = %s, frozen %v, want %s, frozen %v", now, f, want, frozen)
	}
}

// freezeClock calls FreezeClock, and returns the time at which the virtual
// clock stands. It fails the test when the response does not say that the
// clock is frozen.
func freezeClock(t *testing.T, c *client) time.Time {
	t.Helper()
	res, err := c.test.FreezeClock(t.Context(), &osmiav1.FreezeClockRequest{})
	now, frozen := clockOf(t, "FreezeClock", res, err)
	if !frozen {
		t.Errorf("FreezeClock says that the clock is not frozen")
	}
	return now
}

// FreezeClock stops the virtual clock at its time. The clock does not move
// with real time, a second FreezeClock changes nothing, and AdvanceClock
// moves it by exactly its delta and leaves it frozen. UnfreezeClock makes
// it run again from the time at which it stood, with no jump for the time
// for which it stood. GetClock reads the clock and does not move it.
func TestFreezeClockStopsTheVirtualClock(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: InMemoryOnly("TestService is served only with --in-memory"),
		send:   NoTransactions("calls TestService only"),
		run: func(t *testing.T, c combination) {
			cl := newClient(t, startIn(t, c.configuration), c.entryPoint)
			before := osClock.WallNow().Time()
			at := freezeClock(t, cl)
			if after := osClock.WallNow().Time(); at.Before(before) || at.After(after) {
				t.Errorf("FreezeClock stopped the clock at %s, want between %s and %s", at, before, after)
			}
			const wait = 100 * time.Millisecond
			procrunner.WaitWallClockAdvance(t, wait)
			readClock(t, cl, at, true)
			if again := freezeClock(t, cl); !again.Equal(at) {
				t.Errorf("a second FreezeClock stopped the clock at %s, want %s", again, at)
			}
			res, err := cl.test.AdvanceClock(t.Context(), &osmiav1.AdvanceClockRequest{Delta: durationpb.New(time.Hour)})
			at = at.Add(time.Hour)
			if now, frozen := clockOf(t, "AdvanceClock", res, err); !now.Equal(at) || !frozen {
				t.Errorf("AdvanceClock(1h) of a frozen clock = %s, frozen %v, want %s, frozen", now, frozen, at)
			}
			procrunner.WaitWallClockAdvance(t, wait)
			readClock(t, cl, at, true)
			start := osClock.MonoNow()
			un, err := cl.test.UnfreezeClock(t.Context(), &osmiav1.UnfreezeClockRequest{})
			if now, frozen := clockOf(t, "UnfreezeClock", un, err); !now.Equal(at) || frozen {
				t.Errorf("UnfreezeClock = %s, frozen %v, want %s, not frozen", now, frozen, at)
			}
			procrunner.WaitWallClockAdvance(t, wait)
			res2, err := cl.test.GetClock(t.Context(), &osmiav1.GetClockRequest{})
			now, frozen := clockOf(t, "GetClock", res2, err)
			if elapsed := osClock.MonoNow().Sub(start); frozen || now.Before(at.Add(wait)) || now.After(at.Add(elapsed)) {
				t.Errorf("GetClock %s after UnfreezeClock = %s, frozen %v, want between %s and %s, not frozen", wait, now, frozen, at.Add(wait), at.Add(elapsed))
			}
			un, err = cl.test.UnfreezeClock(t.Context(), &osmiav1.UnfreezeClockRequest{})
			if again, frozen := clockOf(t, "UnfreezeClock", un, err); again.Before(now) || frozen {
				t.Errorf("UnfreezeClock of a clock that runs = %s, frozen %v, want %s or later, not frozen", again, frozen, now)
			}
		},
	})
}

// A test reaches the visible_at of a scheduled event exactly: it freezes the
// virtual clock, and advances it by the time from the frozen time to the
// visible_at. AdvanceClock to 1 ns before the visible_at leaves the event
// not visible, and AdvanceClock by the last 1 ns makes it visible before the
// response.
func TestAFrozenClockReachesTheVisibleAtOfAnEventExactly(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: InMemoryOnly("TestService is served only with --in-memory"),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			cl := newClient(t, startIn(t, c.configuration), c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE STREAM ev (type Nullable(STRING), payload Nullable(BYTES))"))
			at := freezeClock(t, cl)
			due := at.Truncate(time.Second).Add(time.Hour)
			cl.emitIn(t, "", sqlStep("EMIT INTO ev (type, payload) VALUES ('due', X'01') VISIBLE AT $p1", timestampValue(due.Unix(), 0)))
			const sql = "SELECT type FROM ev"
			advance(t, cl, due.Sub(at)-time.Nanosecond)
			cl.checkQueryIn(t, "", sql, typeColumn, nil, true)
			if now := advance(t, cl, time.Nanosecond); !now.Equal(due) {
				t.Fatalf("the virtual clock is at %s after the advances, want %s", now, due)
			}
			cl.checkQueryIn(t, "", sql, typeColumn, typeRows("due"), true)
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
