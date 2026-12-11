package harness_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
	"github.com/osmiadb/osmia/test/harness"
)

var start = time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC)

func at(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }

func put(k, v string) logentry.Mutation {
	return logentry.TablePut{Key: []byte(k), Value: []byte(v)}
}

func del(k string) logentry.Mutation { return logentry.TableDelete{Key: []byte(k)} }

func emit(stream logentry.StreamID, position uint64, events ...string) logentry.Mutation {
	a := logentry.StreamAppend{Stream: stream, Position: position}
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
	ops     []harness.Op
	commits []harness.Commit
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
func (r *record) op(o harness.Outcome, lsn logentry.LSN, e logentry.Entry) int {
	r.ops = append(r.ops, harness.Op{ID: len(r.ops), Worker: len(r.ops) % 2, Entry: e, Outcome: o, LSN: lsn})
	return len(r.ops) - 1
}

// commit commits e at the next LSN, and applies it to the state.
func (r *record) commit(t *testing.T, e logentry.Entry) {
	t.Helper()
	lsn := logentry.LSN(len(r.commits) + 1)
	data := encode(t, e)
	r.commits = append(r.commits, harness.Commit{LSN: lsn, Data: data})
	if err := r.m.Apply(lsn, data); err != nil {
		t.Fatalf("Apply the entry at LSN %d: %v", lsn, err)
	}
}

// commitOnly commits e at the next LSN, and does not apply it, for a commit
// order that the State Machine refuses.
func (r *record) commitOnly(t *testing.T, e logentry.Entry) {
	t.Helper()
	r.commits = append(r.commits, harness.Commit{LSN: logentry.LSN(len(r.commits) + 1), Data: encode(t, e)})
}

func (r *record) state(t *testing.T) harness.State {
	t.Helper()
	d, err := r.m.Digest()
	if err != nil {
		t.Fatalf("Digest: %v", err)
	}
	return harness.State{LSN: r.m.AppliedLSN(), Digest: d}
}

// The entries of a history that keeps the invariants.
var (
	entryA = logentry.Entry{LeaderTime: at(0), Mutations: []logentry.Mutation{put("k1", "a"), emit(1, 0, "a.e0", "a.e1")}}
	entryB = logentry.Entry{LeaderTime: at(1), Mutations: []logentry.Mutation{put("k2", "b")}}
	entryC = logentry.Entry{LeaderTime: at(1), Mutations: []logentry.Mutation{emit(1, 2, "c.e0"), del("k1")}}
	entryD = logentry.Entry{LeaderTime: at(2), Mutations: []logentry.Mutation{put("k3", "d")}}
	entryE = logentry.Entry{LeaderTime: at(3), Mutations: []logentry.Mutation{put("k1", "e"), emit(2, 0, "e.e0")}}
)

// goodRecord returns a record that keeps the invariants. It has an operation
// of each outcome: A and E succeed, B fails, C has an unknown outcome and is
// committed, and D has an unknown outcome and is not committed.
func goodRecord(t *testing.T) *record {
	r := newRecord(t)
	r.op(harness.OK, 1, entryA)
	r.op(harness.Fail, 0, entryB)
	r.op(harness.Unknown, 2, entryC)
	r.op(harness.Unknown, 0, entryD)
	r.op(harness.OK, 3, entryE)
	r.commit(t, entryA)
	r.commit(t, entryC)
	r.commit(t, entryE)
	return r
}

// wantViolations fails the test unless vs has one violation of each of the
// invariants in want, in any order, and every message has the text in
// contains.
func wantViolations(t *testing.T, vs []harness.Violation, contains string, want ...string) {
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

func checkHistory(t *testing.T, r *record, state harness.State) []harness.Violation {
	t.Helper()
	vs, err := harness.CheckHistory(r.ops, r.commits, state)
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
	r.op(harness.Unknown, 0, entryA)
	r.commit(t, entryA)
	if vs := checkHistory(t, r, r.state(t)); len(vs) > 0 {
		t.Errorf("CheckHistory found violations in a commit of an operation whose outcome is unknown: %v", vs)
	}
}

func TestCheckHistoryReportsALostEntryOfASucceededOperation(t *testing.T) {
	r := newRecord(t)
	r.op(harness.OK, 1, entryA)
	r.op(harness.OK, 2, entryB)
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
			r.op(harness.Unknown, 1, entryA)
			r.commit(t, tc.part)
			wantViolations(t, checkHistory(t, r, r.state(t)), "not the whole entry of any operation", "TX-2")
		})
	}
}

func TestCheckHistoryReportsAnEntryThatIsCommittedTwice(t *testing.T) {
	r := newRecord(t)
	r.op(harness.OK, 1, entryB)
	r.commit(t, entryB)
	r.commit(t, entryB)
	wantViolations(t, checkHistory(t, r, r.state(t)), "committed twice", "TX-2")
}

func TestCheckHistoryReportsAnEntryAtAnotherLSN(t *testing.T) {
	r := newRecord(t)
	r.op(harness.OK, 1, entryB)
	r.op(harness.OK, 2, entryD)
	r.commitOnly(t, entryD)
	r.commitOnly(t, entryB)
	wantViolations(t, checkHistory(t, r, r.state(t)), "Append gave the entry of operation", "TX-1", "TX-1")
}

func TestCheckHistoryReportsBytesThatAreNotAnEntry(t *testing.T) {
	r := newRecord(t)
	r.op(harness.Unknown, 1, entryB)
	r.commits = append(r.commits, harness.Commit{LSN: 1, Data: []byte{0xff, 0xff, 0xff}})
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
	r.op(harness.OK, 1, entryB)
	r.op(harness.Unknown, 0, entryB)
	r.commit(t, entryB)
	if _, err := harness.CheckHistory(r.ops, r.commits, r.state(t)); err == nil {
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
		replay harness.Replay
		want   []string
	}{
		{"the same state", harness.Replay{Path: harness.PathEmpty, State: live}, nil},
		{"another digest at the same LSN", harness.Replay{Path: harness.PathEmpty, State: other.state(t)}, []string{"TX-1"}},
		{"the same digest at another LSN", harness.Replay{Path: harness.PathEmpty, State: harness.State{LSN: live.LSN + 1, Digest: live.Digest}}, []string{"TX-1"}},
		{"a replay that stopped", harness.Replay{Path: harness.PathEmpty, State: live, Error: "the entry at LSN 3 does not apply"}, []string{"TX-1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantViolations(t, harness.CheckReplay(live, []harness.Replay{tc.replay}), harness.PathEmpty, tc.want...)
		})
	}
}

func TestCheckLeaderTime(t *testing.T) {
	commits := func(t *testing.T, times ...time.Time) []harness.Commit {
		var cs []harness.Commit
		for i, lt := range times {
			cs = append(cs, harness.Commit{LSN: logentry.LSN(i + 1), Data: encode(t, logentry.Entry{LeaderTime: lt, Mutations: []logentry.Mutation{put("k", "v")}})})
		}
		return cs
	}
	t.Run("times that go forward or stay", func(t *testing.T) {
		wantViolations(t, harness.CheckLeaderTime(commits(t, at(0), at(0), at(5), at(5), at(6))), "")
	})
	t.Run("a time that goes back", func(t *testing.T) {
		wantViolations(t, harness.CheckLeaderTime(commits(t, at(0), at(5), at(4), at(6))), "the committed entry at LSN 3", "TX-7")
	})
	t.Run("a time that goes back by a nanosecond", func(t *testing.T) {
		wantViolations(t, harness.CheckLeaderTime(commits(t, at(1), at(1).Add(-time.Nanosecond))), "the committed entry at LSN 2", "TX-7")
	})
	t.Run("an entry without a leader time that can be read", func(t *testing.T) {
		cs := commits(t, at(0))
		cs = append(cs, harness.Commit{LSN: 2, Data: []byte{0xff}})
		wantViolations(t, harness.CheckLeaderTime(cs), "the committed entry at LSN 2", "TX-7")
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
	lines := func(t *testing.T, text ...string) []harness.LogLine {
		l, err := harness.ParseLogLines([]byte(strings.Join(text, "\n") + "\n"))
		if err != nil {
			t.Fatalf("ParseLogLines: %v", err)
		}
		return l
	}
	for _, tc := range []struct {
		name string
		stop func(t *testing.T) harness.Stop
		want []string
	}{
		{"no fault and no stop", func(*testing.T) harness.Stop { return harness.Stop{} }, nil},
		{"a stop after a failed write", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started, written)}
		}, nil},
		{"a stop without a fault", func(*testing.T) harness.Stop {
			return harness.Stop{Stopped: true, Cause: "the state machine refused the entry at LSN 3"}
		}, []string{""}},
		{"no stop after a failed write", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "write_failed", Lines: lines(t, started)}
		}, []string{"EL-3"}},
		{"another exit code", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "write_failed", Stopped: true, ExitCode: 2, Lines: lines(t, started, written)}
		}, []string{"EL-3"}},
		{"the event of another case", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started, corrupt)}
		}, []string{"EL-3"}},
		{"no error line", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started)}
		}, []string{"EL-3"}},
		{"two error lines", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started, written, written)}
		}, []string{"EL-3"}},
		{"a line after the error line", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started, written, debug)}
		}, []string{"EL-3"}},
		{"the lines of a stop that SIGTERM asks for", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "write_failed", Stopped: true, ExitCode: 1, Lines: lines(t, started, stopping, written)}
		}, []string{"EL-3"}},
		{"the line of server_stopping of a stop by itself", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "data_corrupted", Stopped: true, ExitCode: 1, Lines: lines(t, started, stopping, corrupt)}
		}, []string{"EL-3"}},
		{"a stop by itself in the stop that SIGTERM began", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "data_corrupted", Terminated: true, Stopped: true, ExitCode: 1, Lines: lines(t, started, stopping, corrupt)}
		}, nil},
		{"the end of the stop that SIGTERM began before a stop by itself", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "data_corrupted", Terminated: true, Stopped: true, ExitCode: 1, Lines: lines(t, started, stopping, stopped, corrupt)}
		}, []string{"EL-3"}},
		{"two lines of server_stopping before a stop by itself in the stop that SIGTERM began", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "data_corrupted", Terminated: true, Stopped: true, ExitCode: 1, Lines: lines(t, started, stopping, stopping, corrupt)}
		}, []string{"EL-3"}},
		{"a line after the error line of a stop by itself in the stop that SIGTERM began", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "data_corrupted", Terminated: true, Stopped: true, ExitCode: 1, Lines: lines(t, started, corrupt, stopping)}
		}, []string{"EL-3"}},
		{"an expected event that is not a case of a stop", func(t *testing.T) harness.Stop {
			return harness.Stop{Want: "server_started", Stopped: true, ExitCode: 1, Lines: lines(t, started)}
		}, []string{"EL-3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantViolations(t, harness.CheckStop(tc.stop(t)), "", tc.want...)
		})
	}
}

func TestParseLogLinesRefusesALineThatIsNotJSON(t *testing.T) {
	if _, err := harness.ParseLogLines([]byte("{\"level\":\"info\"}\nnot json\n")); err == nil {
		t.Error("ParseLogLines returned no error for a line that is not JSON")
	}
}
