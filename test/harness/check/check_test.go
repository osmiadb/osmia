package check_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
)

var start = time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC)

func at(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }

func put(k, v string) logentry.Mutation {
	return logentry.TablePut{Key: []byte(k), Value: []byte(v)}
}

func del(k string) logentry.Mutation { return logentry.TableDelete{Key: []byte(k)} }

func emit(stream logentry.StreamID, position uint64, events ...string) logentry.Mutation {
	a := logentry.StreamAppend{Stream: stream, Position: logentry.StreamPos(position)}
	for _, ev := range events {
		a.Events = append(a.Events, []byte(ev))
	}
	return a
}

func encode(t *testing.T, e logentry.Entry) []byte {
	t.Helper()
	data, err := logentry.EncodeEntry(e)
	if err != nil {
		t.Fatalf("EncodeEntry: %v", err)
	}
	return data
}

// record is the record of a run that a test builds: the history, the
// commits, and the state that applying the commits builds.
type record struct {
	ops     []history.Op
	commits []history.Commit
	m       *statemachine.Machine
}

// newRecord returns an empty record. Its Machine is on layers in memory, on
// an executor of backgroundtest, and closes at the end of the test.
func newRecord(t *testing.T) *record {
	t.Helper()
	ex := backgroundtest.New(t, clock.Real{})
	m, err := statemachine.Open(vfs.NewMem(), "state", statemachine.Options{Tables: kv.Options{Clock: clock.Real{}, Executor: ex}})
	if err != nil {
		t.Fatalf("Open the state machine: %v", err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil {
			t.Errorf("Close the state machine: %v", err)
		}
	})
	return &record{m: m}
}

// op adds an operation to the history, and returns its index.
func (r *record) op(o history.Outcome, lsn logentry.LSN, e logentry.Entry) int {
	r.ops = append(r.ops, history.Op{ID: len(r.ops), Worker: len(r.ops) % 2, Entry: e, Outcome: o, LSN: lsn})
	return len(r.ops) - 1
}

// commit commits e at the next LSN, and applies it to the state.
func (r *record) commit(t *testing.T, e logentry.Entry) {
	t.Helper()
	lsn := logentry.LSN(len(r.commits) + 1)
	data := encode(t, e)
	r.commits = append(r.commits, history.Commit{LSN: lsn, Data: data})
	if err := r.m.Apply(lsn, data); err != nil {
		t.Fatalf("Apply the entry at LSN %d: %v", lsn, err)
	}
}

// commitOnly commits e at the next LSN, and does not apply it, for a commit
// order that the State Machine refuses.
func (r *record) commitOnly(t *testing.T, e logentry.Entry) {
	t.Helper()
	r.commits = append(r.commits, history.Commit{LSN: logentry.LSN(len(r.commits) + 1), Data: encode(t, e)})
}

func (r *record) state(t *testing.T) check.State {
	t.Helper()
	d, err := r.m.Digest()
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	return check.State{LSN: r.m.AppliedLSN(), Digest: d}
}

// The entries of a history that keeps the invariants.
var (
	entryA = logentry.Entry{LeaderTime: ids.StampOf(at(0)), Mutations: []logentry.Mutation{put("k1", "a"), emit(1, 0, "a.e0", "a.e1")}}
	entryB = logentry.Entry{LeaderTime: ids.StampOf(at(1)), Mutations: []logentry.Mutation{put("k2", "b")}}
	entryC = logentry.Entry{LeaderTime: ids.StampOf(at(2)), Mutations: []logentry.Mutation{emit(1, 2, "c.e0"), del("k1")}}
	entryD = logentry.Entry{LeaderTime: ids.StampOf(at(3)), Mutations: []logentry.Mutation{put("k3", "d")}}
	entryE = logentry.Entry{LeaderTime: ids.StampOf(at(4)), Mutations: []logentry.Mutation{put("k1", "e"), emit(2, 0, "e.e0")}}
)

// goodRecord returns a record that keeps the invariants. It has an operation
// of each outcome: A and E succeed, B fails, C has an unknown outcome and is
// committed, and D has an unknown outcome and is not committed.
func goodRecord(t *testing.T) *record {
	r := newRecord(t)
	r.op(history.OK, 1, entryA)
	r.op(history.Fail, 0, entryB)
	r.op(history.Unknown, 2, entryC)
	r.op(history.Unknown, 0, entryD)
	r.op(history.OK, 3, entryE)
	r.commit(t, entryA)
	r.commit(t, entryC)
	r.commit(t, entryE)
	return r
}

// wantViolations fails the test unless vs has one violation of each of the
// invariants in want, in any order, and every message has the text in
// contains.
func wantViolations(t *testing.T, vs []history.Violation, contains string, want ...string) {
	t.Helper()
	var got []string
	for _, v := range vs {
		got = append(got, v.Invariant)
		if !strings.Contains(v.Message, contains) {
			t.Errorf("violation %q does not say %q", v, contains)
		}
	}
	slices.Sort(got)
	want = slices.Sorted(slices.Values(want))
	if !slices.Equal(got, want) {
		t.Errorf("violations of %q, want %q: %v", got, want, vs)
	}
}

func checkHistory(t *testing.T, r *record, state check.State) []history.Violation {
	t.Helper()
	vs, err := check.CheckHistory(r.ops, r.commits, state)
	if err != nil {
		t.Fatalf("CheckHistory: %v", err)
	}
	return vs
}

func TestCheckHistoryPassesAHistoryThatKeepsTheInvariants(t *testing.T) {
	r := goodRecord(t)
	if vs := checkHistory(t, r, r.state(t)); len(vs) > 0 {
		t.Errorf("CheckHistory found violations in a history that keeps the invariants: %v", vs)
	}
	// An operation whose outcome is unknown, and whose LSN Append did not
	// return, can be committed.
	r = newRecord(t)
	r.op(history.Unknown, 0, entryA)
	r.commit(t, entryA)
	if vs := checkHistory(t, r, r.state(t)); len(vs) > 0 {
		t.Errorf("CheckHistory found violations in a commit of an operation whose outcome is unknown: %v", vs)
	}
}

func TestCheckHistoryReportsALostEntryOfASucceededOperation(t *testing.T) {
	r := newRecord(t)
	r.op(history.OK, 1, entryA)
	r.op(history.OK, 2, entryB)
	r.commit(t, entryA)
	wantViolations(t, checkHistory(t, r, r.state(t)), "operation 1 succeeded at LSN 2", "TX-1")
}

func TestCheckHistoryReportsACommittedEntryOfAFailedOperation(t *testing.T) {
	r := goodRecord(t)
	r.commitOnly(t, entryB)
	wantViolations(t, checkHistory(t, r, r.state(t)), "operation 1 failed", "TX-2")
}

func TestCheckHistoryReportsAPartOfAnEntry(t *testing.T) {
	for _, tc := range []struct {
		name string
		part logentry.Entry
	}{
		{"the table change without the events", logentry.Entry{LeaderTime: entryA.LeaderTime, Mutations: entryA.Mutations[:1]}},
		{"the events without the table change", logentry.Entry{LeaderTime: entryA.LeaderTime, Mutations: entryA.Mutations[1:]}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// An operation whose outcome is unknown may be committed or
			// not, and never in part.
			r := newRecord(t)
			r.op(history.Unknown, 1, entryA)
			r.commit(t, tc.part)
			wantViolations(t, checkHistory(t, r, r.state(t)), "not the whole entry of any operation", "TX-2")
		})
	}
}

func TestCheckHistoryReportsAnEntryThatIsCommittedTwice(t *testing.T) {
	r := newRecord(t)
	r.op(history.OK, 1, entryB)
	r.commit(t, entryB)
	r.commitOnly(t, entryB)
	wantViolations(t, checkHistory(t, r, r.state(t)), "committed twice", "TX-2")
}

func TestCheckHistoryReportsAnEntryAtAnotherLSN(t *testing.T) {
	r := newRecord(t)
	r.op(history.OK, 1, entryB)
	r.op(history.OK, 2, entryD)
	r.commitOnly(t, entryD)
	r.commitOnly(t, entryB)
	wantViolations(t, checkHistory(t, r, r.state(t)), "Append gave the entry of operation", "TX-1", "TX-1")
}

func TestCheckHistoryReportsBytesThatAreNotAnEntry(t *testing.T) {
	r := newRecord(t)
	r.op(history.Unknown, 1, entryB)
	r.commits = append(r.commits, history.Commit{LSN: 1, Data: []byte{0xff, 0xff, 0xff}})
	wantViolations(t, checkHistory(t, r, r.state(t)), "is not the entry of any operation", "TX-2")
}

func TestCheckHistoryReportsAStateWithAPartOfAnEntry(t *testing.T) {
	r := goodRecord(t)
	// The state applied the entry of E without its events.
	part := newRecord(t)
	part.commit(t, entryA)
	part.commit(t, entryC)
	part.commit(t, logentry.Entry{LeaderTime: entryE.LeaderTime, Mutations: entryE.Mutations[:1]})
	wantViolations(t, checkHistory(t, r, part.state(t)), "state of no prefix of the committed entries", "TX-2")
}

func TestCheckHistoryReportsAStateThatLostCommittedEntries(t *testing.T) {
	r := goodRecord(t)
	before := newRecord(t)
	before.commit(t, entryA)
	wantViolations(t, checkHistory(t, r, before.state(t)), "the state of the entries up to LSN 1", "TX-1")
}

func TestCheckHistoryFailsWhenTwoOperationsSendTheSameEntry(t *testing.T) {
	r := newRecord(t)
	r.op(history.OK, 1, entryB)
	r.op(history.Unknown, 0, entryB)
	r.commit(t, entryB)
	if _, err := check.CheckHistory(r.ops, r.commits, r.state(t)); err == nil {
		t.Error("CheckHistory returned no error for two operations that send the same entry")
	}
}

func TestCheckReplay(t *testing.T) {
	r := goodRecord(t)
	live := r.state(t)
	other := newRecord(t)
	other.commit(t, entryA)
	other.commit(t, entryC)
	other.commit(t, entryD)
	for _, tc := range []struct {
		name   string
		replay check.Replay
		want   []string
	}{
		{"the same state", check.Replay{Path: check.PathEmpty, State: live}, nil},
		{"another digest at the same LSN", check.Replay{Path: check.PathEmpty, State: other.state(t)}, []string{"TX-1"}},
		{"the same digest at another LSN", check.Replay{Path: check.PathEmpty, State: check.State{LSN: live.LSN + 1, Digest: live.Digest}}, []string{"TX-1"}},
		{"a replay that stopped", check.Replay{Path: check.PathEmpty, State: live, Error: "the entry at LSN 3 does not apply"}, []string{"TX-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantViolations(t, check.CheckReplay(live, []check.Replay{tc.replay}), check.PathEmpty, tc.want...)
		})
	}
}

func TestCheckLeaderTime(t *testing.T) {
	commits := func(t *testing.T, times ...time.Time) []history.Commit {
		var cs []history.Commit
		for i, lt := range times {
			cs = append(cs, history.Commit{LSN: logentry.LSN(i + 1), Data: encode(t, logentry.Entry{LeaderTime: ids.StampOf(lt), Mutations: []logentry.Mutation{put("k", "v")}})})
		}
		return cs
	}
	t.Run("stamps that strictly grow", func(t *testing.T) {
		wantViolations(t, check.CheckLeaderTime(commits(t, at(0), at(1), at(5), at(6))), "")
	})
	t.Run("a stamp equal to the one before", func(t *testing.T) {
		wantViolations(t, check.CheckLeaderTime(commits(t, at(0), at(0))), "the committed entry at LSN 2", "TX-7")
	})
	t.Run("a stamp that goes back", func(t *testing.T) {
		wantViolations(t, check.CheckLeaderTime(commits(t, at(0), at(5), at(4), at(6))), "the committed entry at LSN 3", "TX-7")
	})
	t.Run("an entry without a stamp that can be read", func(t *testing.T) {
		cs := commits(t, at(0))
		cs = append(cs, history.Commit{LSN: 2, Data: []byte{0xff}})
		wantViolations(t, check.CheckLeaderTime(cs), "the committed entry at LSN 2", "TX-7")
	})
}

func TestCheckStop(t *testing.T) {
	const (
		started  = `{"time":"2026-11-30T00:00:00Z","level":"info","event":"server_started","message":"server started"}`
		written  = `{"time":"2026-11-30T00:00:01Z","level":"error","event":"write_failed","message":"write could not be made durable"}`
		corrupt  = `{"time":"2026-11-30T00:00:01Z","level":"error","event":"data_corrupted","message":"committed data could not be read correctly"}`
		stopping = `{"time":"2026-11-30T00:00:02Z","level":"info","event":"server_stopping","message":"server stopping"}`
		stopped  = `{"time":"2026-11-30T00:00:03Z","level":"info","event":"server_stopped","message":"server stopped"}`
		debug    = `{"time":"2026-11-30T00:00:02Z","level":"debug","message":"a detail"}`
	)
	lines := func(t *testing.T, text ...string) []check.LogLine {
		l, err := check.ParseLogLines([]byte(strings.Join(text, "\n") + "\n"))
		if err != nil {
			t.Fatalf("ParseLogLines: %v", err)
		}
		return l
	}
	for _, tc := range []struct {
		name string
		stop func(t *testing.T) check.Stop
		want []string
	}{
		{"no fault and no stop", func(*testing.T) check.Stop { return check.Stop{} }, nil},
		{"a stop after a failed write", func(t *testing.T) check.Stop {
			return check.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started, written)}
		}, nil},
		{"a stop without a fault", func(*testing.T) check.Stop {
			return check.Stop{Stopped: true, Cause: "the state machine refused the entry at LSN 3"}
		}, []string{""}},
		{"no stop after a failed write", func(t *testing.T) check.Stop {
			return check.Stop{Want: "write_failed", Lines: lines(t, started)}
		}, []string{"EL-3"}},
		{"another exit code", func(t *testing.T) check.Stop {
			return check.Stop{Want: "write_failed", Stopped: true, ExitCode: 2, Lines: lines(t, started, written)}
		}, []string{"EL-3"}},
		{"the event of another case", func(t *testing.T) check.Stop {
			return check.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started, corrupt)}
		}, []string{"EL-3"}},
		{"no error line", func(t *testing.T) check.Stop {
			return check.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started)}
		}, []string{"EL-3"}},
		{"two error lines", func(t *testing.T) check.Stop {
			return check.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started, written, written)}
		}, []string{"EL-3"}},
		{"a line after the error line", func(t *testing.T) check.Stop {
			return check.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started, written, debug)}
		}, []string{"EL-3"}},
		{"the lines of a stop that SIGTERM asks for", func(t *testing.T) check.Stop {
			return check.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started, stopping, written)}
		}, []string{"EL-3"}},
		{"the line of server_stopping of a stop by itself", func(t *testing.T) check.Stop {
			return check.Stop{Want: "data_corrupted", Stopped: true, ExitCode: 1, Lines: lines(t, started, stopping, corrupt)}
		}, []string{"EL-3"}},
		{"a stop by itself in the stop that SIGTERM began", func(t *testing.T) check.Stop {
			return check.Stop{Want: "data_corrupted", Terminated: true, Stopped: true, ExitCode: 1, Lines: lines(t, started, stopping, corrupt)}
		}, nil},
		{"the end of the stop that SIGTERM began before a stop by itself", func(t *testing.T) check.Stop {
			return check.Stop{Want: "data_corrupted", Terminated: true, Stopped: true, ExitCode: 1, Lines: lines(t, started, stopping, stopped, corrupt)}
		}, []string{"EL-3"}},
		{"two lines of server_stopping before a stop by itself in the stop that SIGTERM began", func(t *testing.T) check.Stop {
			return check.Stop{Want: "data_corrupted", Terminated: true, Stopped: true, ExitCode: 1, Lines: lines(t, started, stopping, stopping, corrupt)}
		}, []string{"EL-3"}},
		{"a line after the error line of a stop by itself in the stop that SIGTERM began", func(t *testing.T) check.Stop {
			return check.Stop{Want: "data_corrupted", Terminated: true, Stopped: true, ExitCode: 1, Lines: lines(t, started, corrupt, stopping)}
		}, []string{"EL-3"}},
		{"an expected event that is not a case of a stop", func(t *testing.T) check.Stop {
			return check.Stop{Want: "server_started", Stopped: true, ExitCode: 1, Lines: lines(t, started)}
		}, []string{"EL-3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantViolations(t, check.CheckStop(tc.stop(t), nil), "", tc.want...)
		})
	}
}

func TestCheckStopReturnsBothWindowAndStopViolations(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	badWindows := []history.DiskSpaceWindow{{
		SetMark: opt.Some(history.DiskSpaceMark{At: 1, ServerTime: t0, SpaceGen: 5, StopBytes: 100, AvailBytes: 50}),
		AckMark: opt.Some(history.DiskSpaceMark{At: 2, ServerTime: t0, SpaceGen: 4, StopBytes: 100, AvailBytes: 50}),
	}}
	// Both OP-2 (invalid window) and SE-1 (engine stop) must be returned.
	vsEngine := check.CheckStop(check.Stop{Stopped: true, Cause: "storage invariant violated (SE-1)"}, badWindows)
	var sawOP2, sawSE1 bool
	for _, v := range vsEngine {
		if v.Invariant == "OP-2" {
			sawOP2 = true
		}
		if v.Invariant == "SE-1" {
			sawSE1 = true
		}
	}
	if !sawOP2 || !sawSE1 {
		t.Fatalf("CheckStop(badWindows, SE-1) = %v, want both OP-2 and SE-1", vsEngine)
	}

	// Both OP-2 (invalid window) and EL-3 (missing stop after write_failed) must be returned.
	vsEL3 := check.CheckStop(check.Stop{Want: "write_failed", Stopped: false}, badWindows)
	sawOP2 = false
	sawEL3 := false
	for _, v := range vsEL3 {
		if v.Invariant == "OP-2" {
			sawOP2 = true
		}
		if v.Invariant == "EL-3" {
			sawEL3 = true
		}
	}
	if !sawOP2 || !sawEL3 {
		t.Fatalf("CheckStop(badWindows, EL-3) = %v, want both OP-2 and EL-3", vsEL3)
	}
}

func TestParseLogLinesRefusesALineThatIsNotJSON(t *testing.T) {
	if _, err := check.ParseLogLines([]byte("{\"level\":\"info\"}\nnot json\n")); err == nil {
		t.Error("ParseLogLines returned no error for a line that is not JSON")
	}
}
