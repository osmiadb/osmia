package harness

import (
	"bytes"
	"errors"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/test/harness/check"
	"github.com/osmiadb/osmia/test/harness/history"
	"github.com/osmiadb/osmia/test/harness/workload"

	"connectrpc.com/connect/v2"
)

// TestOutcomeOfAnErrorThatTheClientMadeIsUnknown checks that an error with
// the code INTERNAL that the client made, such as a response that ends in
// the middle because a kill ended the server process, is an error of the
// transport, and not an error of a defect in the DB. Only an error that the
// server sent has the code INTERNAL in the history, which the checkers
// report.
func TestOutcomeOfAnErrorThatTheClientMadeIsUnknown(t *testing.T) {
	for _, tc := range []struct {
		err  *connect.Error
		code string
	}{
		{connect.NewError(connect.CodeInternal, "protocol error: incomplete envelope: unexpected EOF"), ""},
		{connect.NewError(connect.CodeInternal, "a defect").WithRemote(), workload.CodeInternal},
	} {
		o, code, reason, err := outcomeOf(tc.err)
		if err != nil || o != history.Unknown || code != tc.code || reason != "" {
			t.Errorf("outcomeOf(%v, remote %t) = %s, %q, %q, %v, want %s, %q, no reason, no error", tc.err, tc.err.IsRemote(), o, code, reason, err, history.Unknown, tc.code)
		}
	}
}

// TestLinkIntoKeepsASegmentThatAKilledProcessKept checks that the disk of a
// server process keeps a WAL segment again when it has the second name of
// the segment already: a kill can land after the keep and before the
// removal, and the next start removes the segment again. Another file with
// the name of the segment is an error.
func TestLinkIntoKeepsASegmentThatAKilledProcessKept(t *testing.T) {
	dir, keep := t.TempDir(), t.TempDir()
	segment := filepath.Join(dir, "00000000000000000001.wal")
	if err := os.WriteFile(segment, []byte("frames"), 0o644); err != nil {
		t.Fatal(err)
	}
	link := linkInto(keep)
	for range 2 {
		if err := link(segment); err != nil {
			t.Fatalf("keep the segment: %v", err)
		}
	}
	other := filepath.Join(dir, "other", "00000000000000000001.wal")
	if err := os.Mkdir(filepath.Dir(other), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(other, []byte("other frames"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := link(other); err == nil {
		t.Error("the keep of another segment with the name of a kept segment succeeded, want an error")
	}
}

// TestTraceTellsWhereAKillLanded checks the scenes of a kill from the end of
// a trace: a kill at the sync of a frame after the write of the frame, and a
// kill at an operation of a checkpoint.
func TestTraceTellsWhereAKillLanded(t *testing.T) {
	frame := traceLine{Op: traceWrite, File: "1.wal", Off: 64, Len: 10}
	for _, tc := range []struct {
		name                    string
		trace                   []traceLine
		groupCommit, checkpoint bool
	}{
		{"at the sync of a frame", []traceLine{frame, {Op: traceKill, File: "1.wal"}}, true, false},
		{"at the sync of a frame, with no line of the kill", []traceLine{frame}, true, false},
		{"in a checkpoint after a frame", []traceLine{frame, {Op: traceKillCheckpoint, File: "00000000000000000003.manifest"}}, true, true},
		{"in a checkpoint after a sync", []traceLine{frame, {Op: traceSync, File: "1.wal"}, {Op: traceKillCheckpoint, File: "1.wal"}}, false, true},
		{"after a sync", []traceLine{frame, {Op: traceSync, File: "1.wal"}}, false, false},
	} {
		if got := killedInGroupCommit(tc.trace); got != tc.groupCommit {
			t.Errorf("%s: killedInGroupCommit = %t, want %t", tc.name, got, tc.groupCommit)
		}
		if got := killedInCheckpoint(tc.trace); got != tc.checkpoint {
			t.Errorf("%s: killedInCheckpoint = %t, want %t", tc.name, got, tc.checkpoint)
		}
	}
}

// runServerFaultLives runs the lives of run on a server, and fails the test
// on an error of the harness and on each violation.
func runServerFaultLives(t *testing.T, run serverRun) *Result {
	t.Helper()
	NeedProcesses(t)
	res, injected, err := runServerFault(Context(t), t.TempDir(), run)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range res.Violations {
		t.Error(v)
	}
	if injected != 1 {
		t.Errorf("the run injected its fault %d times, want 1", injected)
	}
	return res
}

// wantServerRecovered fails the test unless the last life of the run started
// the server again, and the state of its stop is the state of the replay of
// the committed entries.
func wantServerRecovered(t *testing.T, res *Result) {
	t.Helper()
	if len(res.Replays) != 1 || res.Live.LSN == 0 || res.Replays[0].State != res.Live || len(res.Commits) < int(res.Live.LSN) {
		t.Errorf("the run kept the state %s and the replays %+v of %d commits, want the state of the replay of every commit", res.Live, res.Replays, len(res.Commits))
	}
}

// fillers returns the number of the batches in the history that a life sent
// after the workers of the load.
func fillers(t *testing.T, res *Result) int {
	t.Helper()
	ops, err := history.Ops(res.History)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, op := range ops {
		if slices.ContainsFunc(op.Request.Steps(), func(s history.Step) bool {
			return workload.IsMarkerInsert(s.SQL) && len(s.Params) == 1 && s.Params[0].Int64 != nil && *s.Params[0].Int64 >= workload.FillerMarkers
		}) {
			n++
		}
	}
	return n
}

// TestFillersCountsOnlyMarkerInserts checks that fillers counts marker inserts
// at or above FillerMarkers and ignores queries with a parameter that large.
func TestFillersCountsOnlyMarkerInserts(t *testing.T) {
	query := history.Request{
		Body: history.QueryRequest{
			Step: history.Step{
				SQL:    "SELECT k, n, b, w FROM t0 WHERE n >= $p1 ORDER BY k ASC",
				Params: []history.Value{history.Int64Value(workload.FillerMarkers)},
			},
		},
	}
	filler := history.Request{
		Body: history.ExecuteTxRequest{
			Steps: workload.FillerOp(0).Steps(),
		},
	}
	queryRes := &Result{History: []history.Event{
		{Index: 0, Op: 0, Kind: history.InvokeRequestEvent{Request: query}},
		{Index: 1, Op: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
	}}
	if got := fillers(t, queryRes); got != 0 {
		t.Errorf("fillers(query with param %d) = %d, want 0", workload.FillerMarkers, got)
	}
	fillerRes := &Result{History: []history.Event{
		{Index: 0, Op: 0, Kind: history.InvokeRequestEvent{Request: filler}},
		{Index: 1, Op: 0, Kind: history.EndRequestEvent{Outcome: history.OK}},
	}}
	if got := fillers(t, fillerRes); got != 1 {
		t.Errorf("fillers(FillerOp(0)) = %d, want 1", got)
	}
}

// killCase is a kill of a server process in a test.
type killCase struct {
	name string
	kill serverKill
	// scene is the scene of the kill, or "".
	scene string
	// fillers says that the life sends batches after the workers of the
	// load, until the kill lands. The test does not check it for a kill at
	// a time, which lands before or after the workers end, as fast as the
	// machine runs the load.
	fillers bool
	// lateExit makes the life see the exit of the server only when it waits
	// for it, after the workers end on the errors of the kill.
	lateExit bool
}

// testKills runs each kill of cases on a server with the seed, and starts
// the server again. The restart recovers, and the checks pass.
func testKills(t *testing.T, seed Seed, cases []killCase) {
	NeedProcesses(t)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			k := tc.kill
			res := runServerFaultLives(t, serverRun{seed: seed, lives: []serverLife{{load: true, small: true, kill: &k}, {small: true}}, lateExit: tc.lateExit})
			if res.Killed != 1 {
				t.Errorf("a kill ended %d lives, want 1", res.Killed)
			}
			if tc.scene != "" && res.Scenes[tc.scene] != 1 {
				t.Errorf("the run counted the scene %s %d times, want 1", tc.scene, res.Scenes[tc.scene])
			}
			if n := fillers(t, res); k.After == 0 && (n > 0) != tc.fillers {
				t.Errorf("the life sent %d batches after the workers of the load, want some: %t", n, tc.fillers)
			}
			wantServerRecovered(t, res)
		})
	}
}

// TestKillsOfAServer kills a server process in each way of each build, and
// starts it again on its data directory. The kill at the sync of a WAL frame
// lands in the middle of a commit. A kill at a frame that the load does not
// reach lands after more batches. A kill in the load needs no more batches,
// also when the harness sees the exit of the process only after the workers
// end.
func TestKillsOfAServer(t *testing.T) {
	testKills(t, 20261201, []killCase{
		{name: "at a time", kill: serverKill{After: serverKillWindow / 2}},
		{name: "at an event of the history", kill: serverKill{Events: 40}},
		{name: "at an event of the history, with the exit seen late", kill: serverKill{Events: 40}, lateExit: true},
		{name: "at the sync of a WAL frame", kill: serverKill{FrameSync: 8}, scene: check.SceneKillInGroupCommit},
		{name: "at the sync of a WAL frame, with the exit seen late", kill: serverKill{FrameSync: 8}, scene: check.SceneKillInGroupCommit, lateExit: true},
		{name: "at the sync of a WAL frame after the load", kill: serverKill{FrameSync: 2000}, scene: check.SceneKillInGroupCommit, fillers: true},
	})
}

// TestStopCheckOnAChangedBitOfAFrameOfAServer changes a bit of a committed
// WAL frame of a server: of a frame before the last one, and of the last
// one. The server stops with data_corrupted at each start. After the bit is
// changed back, the server starts, and the checks pass.
func TestStopCheckOnAChangedBitOfAFrameOfAServer(t *testing.T) {
	for _, last := range []bool{false, true} {
		res := runServerFaultLives(t, serverRun{seed: 3, lives: planServerFlip(3, last)})
		if res.Stop.Want != "data_corrupted" || !res.Stop.Stopped {
			t.Errorf("last %t: the run kept the stop %+v, want a stop with data_corrupted", last, res.Stop)
		}
		if got := res.Scenes[check.SceneStopOnChecksum]; got != 1 {
			t.Errorf("last %t: the run counted the scene %s %d times, want 1", last, check.SceneStopOnChecksum, got)
		}
		wantServerRecovered(t, res)
	}
}

// TestFlipFrameChangesTheLastFrameThatEndsInAZero changes a bit of a last
// WAL frame whose last byte is zero, as the last frame of a server can be.
// A crash explains a frame that ends in a zero, so the change must make the
// last byte not zero, and the frame then has a change that a crash cannot
// explain.
func TestFlipFrameChangesTheLastFrameThatEndsInAZero(t *testing.T) {
	dir := t.TempDir()
	const header, size = 64, 4096
	data := make([]byte, header+2*size)
	for i := range data {
		data[i] = 0xa5
	}
	data[len(data)-1] = 0
	if err := os.WriteFile(filepath.Join(dir, "1.wal"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	frames := []frameWrite{{File: "1.wal", Off: header, Len: size}, {File: "1.wal", Off: header + size, Len: size}}
	for seed := range uint64(4) {
		c, err := flipFrame(dir, frames, Flip{Last: true, Seed: seed})
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		got, err := os.ReadFile(filepath.Join(dir, "1.wal"))
		if err != nil {
			t.Fatal(err)
		}
		if crashExplains(got[header+size:], header+size) {
			t.Errorf("seed %d: the change at byte %d leaves a last frame that a crash explains", seed, c.off)
		}
		if err := c.undo(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestFlipServerFrameCutsTheFrameThatTheTraceDoesNotHave changes a bit of
// the last frame of a server whose segment holds one more frame than the
// trace: SIGKILL ended the process after the write of that frame, and before
// the line of the write in the trace. The harness cuts that frame, and
// changes a bit of the last frame of the trace, which then ends the segment.
func TestFlipServerFrameCutsTheFrameThatTheTraceDoesNotHave(t *testing.T) {
	dir := t.TempDir()
	const header, size, untraced = 64, 4096, 62
	data := make([]byte, header+2*size+untraced)
	for i := range data {
		data[i] = 0xa5
	}
	path := filepath.Join(dir, "1.wal")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	frames := []frameWrite{{File: "1.wal", Off: header, Len: size}, {File: "1.wal", Off: header + size, Len: size}}
	c, err := flipServerFrame(dir, frames, Flip{Last: true, Seed: 1})
	if err != nil {
		t.Fatalf("flipServerFrame with a frame after the last frame of the trace: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := header + 2*size; len(got) != want {
		t.Fatalf("the segment has %d bytes after the change, want the %d bytes up to the end of the last frame of the trace", len(got), want)
	}
	if c.off < header+size {
		t.Errorf("the change is at byte %d, want a byte of the last frame of the trace, which starts at byte %d", c.off, header+size)
	}
	if bytes.Equal(got, data[:len(got)]) {
		t.Error("the change left every byte of the segment as it was")
	}
	if err := c.undo(); err != nil {
		t.Fatal(err)
	}
	if got, err = os.ReadFile(path); err != nil || !bytes.Equal(got, data[:len(got)]) {
		t.Errorf("after the change back, the segment is not the frames of the trace: %v", err)
	}
}

// TestAKillWhileTheScenesAreWrittenLeavesNoPartOfTheFile checks the file of
// the counts of the scenes of a server process. A kill of the process in the
// middle of the write leaves the file that the process writes first, and no
// file at the path that the harness reads: the harness reads no counts, and
// no part of a file. A write that ends leaves the whole file at the path.
func TestAKillWhileTheScenesAreWrittenLeavesNoPartOfTheFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "life-0.scenes")
	// The state that a kill in the middle of the write leaves.
	if err := os.WriteFile(path+".tmp", []byte(`{"batch_re`), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := readScenes(path); err != nil || len(got) != 0 {
		t.Fatalf("readScenes after a kill in the middle of the write = %v, %v, want no counts and no error", got, err)
	}
	writeScenes(path)
	got, err := readScenes(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := len(serverSceneNames); len(got) != want {
		t.Errorf("readScenes after the write = %v, want the %d counts of serverSceneNames", got, want)
	}
	if _, err := os.Stat(path + ".tmp"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("after the write, the file %s.tmp exists: %v", path, err)
	}
}

// The harness takes a stop after its SIGTERM as a stop that SIGTERM began
// only when the server answered every request of the life while it served.
// A request whose outcome is not known can have ended in a stop by itself
// before SIGTERM, and a server that stops refuses a request with
// LEADER_UNAVAILABLE. The requests of the other lives do not count.
func TestTheServerAnsweredEveryRequestOfALifeOnlyWhenNoOutcomeIsUnknown(t *testing.T) {
	answered := func(h []history.Event, life int) bool {
		t.Helper()
		ok, err := answeredAll(h, life)
		if err != nil {
			t.Fatal(err)
		}
		return ok
	}
	h := queryHistory("SELECT k FROM ex ORDER BY k", history.StringValue("a"), history.StringValue("b"))
	if !answered(h, 2) {
		t.Error("a life whose requests all succeeded has a request without an answer")
	}
	failed := history.Request{Life: 2, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT * FROM d0"}}}
	h = append(h,
		history.Event{Index: len(h), Op: 2, Kind: history.InvokeRequestEvent{Request: failed}},
		history.Event{Index: len(h) + 1, Op: 2, Kind: history.EndRequestEvent{Outcome: history.Fail, Code: opt.Some("not_found"), Reason: opt.Some("OBJECT_NOT_FOUND")}},
	)
	if !answered(h, 2) {
		t.Error("a request that failed with an answer of the server has no answer")
	}
	refused := history.Request{Life: 3, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT k FROM ex ORDER BY k"}}}
	h3 := append(slices.Clone(h),
		history.Event{Index: len(h), Op: 3, Kind: history.InvokeRequestEvent{Request: refused}},
		history.Event{Index: len(h) + 1, Op: 3, Kind: history.EndRequestEvent{Outcome: history.Fail, Code: opt.Some("unavailable"), Reason: opt.Some("LEADER_UNAVAILABLE")}},
	)
	if answered(h3, 3) {
		t.Error("a request that a stopping server refused with LEADER_UNAVAILABLE has an answer of a server that serves")
	}
	cut := history.Request{Life: 2, Body: history.QueryRequest{Step: history.Step{SQL: "SELECT k FROM ex ORDER BY k"}}}
	h = append(h, history.Event{Index: len(h), Op: 3, Kind: history.InvokeRequestEvent{Request: cut}})
	if answered(h, 2) {
		t.Error("a request without an end has an answer")
	}
	if !answered(h, 1) {
		t.Error("a request of another life without an end counts for the life")
	}
}

// A jump of the clock of a server back records its life in
// WallClockBackLives before the server moves its clock, so that a life that
// ends before the reply of the server is recorded too. A jump forward records
// no life.
func TestAJumpOfTheClockBackRecordsItsLifeBeforeTheClockMoves(t *testing.T) {
	for _, tc := range []struct {
		by   time.Duration
		want map[int]bool
	}{
		{by: -time.Hour, want: map[int]bool{3: true}},
		{by: time.Hour, want: nil},
	} {
		lives := &serverLives{}
		var atSet map[int]bool
		sets := 0
		c := &serverClock{
			steps: []workload.ClockStep{{At: 0, Kind: workload.StepWall{By: tc.by}}},
			setClock: func(at time.Time) (controlResponse, error) {
				sets++
				atSet = maps.Clone(lives.wallClockBackLives)
				return controlResponse{Now: at.UTC().Format(time.RFC3339Nano)}, nil
			},
			onBack: func() { lives.recordWallClockBack(3) },
		}
		c.at(1)
		if c.err != nil || sets != 1 {
			t.Fatalf("jump by %s: %d sets of the clock, %v, want 1", tc.by, sets, c.err)
		}
		if !maps.Equal(atSet, tc.want) || !maps.Equal(lives.wallClockBackLives, tc.want) {
			t.Errorf("jump by %s: the lives with a step back = %v when the clock moved and %v after, want %v", tc.by, atSet, lives.wallClockBackLives, tc.want)
		}
	}
}
