//go:build osmiatest

package testport

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/testkit/leakcheck"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// TestMain fails the run when the tests left a fault on, a defect on, or a
// count of a scene. The state of the ports belongs to the process, so a test
// that leaves it changed changes the result of the tests that run after it.
func TestMain(m *testing.M) {
	code := leakcheck.Run(m)
	if left := stateLeft(); left != "" && code == 0 {
		code = 1
		if _, err := fmt.Fprintf(os.Stderr, "testport: a test left the state of the ports changed: %s\n", left); err != nil {
			code = 2
		}
	}
	os.Exit(code)
}

// stateLeft names each fault that is on, each defect that is on, and each
// scene that has a count. It returns "" when the state of the ports is the
// state of a new process.
func stateLeft() string {
	mu.Lock()
	defer mu.Unlock()
	var left []string
	for p, on := range faults {
		if on {
			left = append(left, fmt.Sprintf("the %s fault %s is on", p.kind, p.name))
		}
	}
	for name, on := range defects {
		if on {
			left = append(left, fmt.Sprintf("the defect %s is on", name))
		}
	}
	for name, n := range scenes {
		if n != 0 {
			left = append(left, fmt.Sprintf("the scene %s has the count %d", name, n))
		}
	}
	if smallThresholds {
		left = append(left, "the small thresholds are on")
	}
	if dmlChunkRows != 0 {
		left = append(left, fmt.Sprintf("dml chunk rows override is %d", dmlChunkRows))
	}
	if historyWindow != 0 {
		left = append(left, fmt.Sprintf("history window override is %s", historyWindow))
	}
	if historyPoolCap != 0 {
		left = append(left, fmt.Sprintf("history pool cap override is %d", historyPoolCap))
	}
	clockMu.Lock()
	defer clockMu.Unlock()
	if clockStopped {
		left = append(left, "the clock is stopped at "+clockAt.String())
	}
	if monoAdvance != 0 {
		left = append(left, "the monotonic clock advance is "+monoAdvance.String())
	}
	slices.Sort(left)
	return strings.Join(left, "; ")
}

// keepState puts the state of the ports back, when the test ends, to what it
// is now. A test that changes the state calls it first. So the test that
// runs after it finds the state that this test found.
func keepState(t *testing.T) {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	f, s, d, small, chunkRows := maps.Clone(faults), maps.Clone(scenes), maps.Clone(defects), smallThresholds, dmlChunkRows
	hWin, hCap := historyWindow, historyPoolCap
	clockMu.Lock()
	defer clockMu.Unlock()
	stopped, at, mono := clockStopped, clockAt, monoAdvance
	t.Cleanup(func() {
		mu.Lock()
		defer mu.Unlock()
		faults, scenes, defects, smallThresholds, dmlChunkRows = f, s, d, small, chunkRows
		historyWindow, historyPoolCap = hWin, hCap
		clockMu.Lock()
		defer clockMu.Unlock()
		clockStopped, clockAt, monoAdvance = stopped, at, mono
	})
}

// useNames makes the ports take the names of m, and not the names of the
// list, until the test ends. A test of the ports uses names of its own, so
// that the check that a test uses each name of the list does not count it.
func useNames(t *testing.T, m map[string]PortKind) {
	t.Helper()
	before := names
	names = m
	t.Cleanup(func() { names = before })
}

// listen listens on a new Unix domain socket, and sets ControlEnv to its path.
func listen(t *testing.T) net.Listener {
	t.Helper()
	// A socket path has a short limit, so the directory is not t.TempDir.
	dir, err := os.MkdirTemp("", "testport-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	path := filepath.Join(dir, "control.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := ln.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Setenv(ControlEnv, path)
	return ln
}

// awaitReleased waits until the control connection has ended.
func awaitReleased() {
	mu.Lock()
	defer mu.Unlock()
	for !released {
		changed.Wait()
	}
}

// asyncStart is a call of Start beside the test. Start waits for the
// requests of the test, so it runs beside the test.
type asyncStart struct {
	call *testworkers.Calls
	// returned is set when Start has returned err.
	returned atomic.Bool
	err      error
}

// startAsync calls Start beside the test.
func startAsync() *asyncStart {
	a := &asyncStart{}
	a.call = testworkers.Start(1, func(int) error {
		a.err = Start()
		a.returned.Store(true)
		return nil
	})
	return a
}

// wait waits until Start returns, and returns its result.
func (a *asyncStart) wait() error {
	if err := a.call.Wait(); err != nil {
		return err
	}
	return a.err
}

func TestRequestsChangeAndReadThePorts(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{
		"sync":  PortDiskFault,
		"skip":  PortDefect,
		"other": PortDefect,
		"split": PortScene,
		"never": PortScene,
	})
	ln := listen(t)
	started := startAsync()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
		// The connection of Start keeps serving after Start returned. Its
		// end releases the stalls of every connection, so it must not come
		// during a later test.
		awaitReleased()
	}()
	r := bufio.NewScanner(conn)
	send := func(req string) map[string]any {
		t.Helper()
		if _, err := conn.Write([]byte(req + "\n")); err != nil {
			t.Fatal(err)
		}
		if !r.Scan() {
			t.Fatalf("no response to %s: %v", req, r.Err())
		}
		var got map[string]any
		if err := json.Unmarshal(r.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		return got
	}

	send(`{"op":"fault","kind":"disk","name":"sync","on":true}`)
	send(`{"op":"defect","name":"skip","on":true}`)
	if !Fault(Disk, "sync") || !Defect("skip") || Defect("other") {
		t.Error("the requests did not turn on exactly the fault and the defect they name")
	}
	send(`{"op":"defect","name":"skip","on":false}`)
	if Defect("skip") {
		t.Error("the defect is on after the request that turns it off")
	}
	Scene("split")
	Scene("split")
	if got := send(`{"op":"scene","name":"split"}`); got["count"] != 2.0 {
		t.Errorf("scene count = %v, want 2", got["count"])
	}
	if got := send(`{"op":"scene","name":"never"}`); got["count"] != 0.0 {
		t.Errorf("scene count of a scene that did not happen = %v, want 0", got["count"])
	}
	if got := SceneCount("split"); got != 2 {
		t.Errorf("SceneCount = %d, want 2", got)
	}
	if got := Threshold(100, 1); got != 100 {
		t.Errorf("Threshold before the threshold request = %d, want the release size 100", got)
	}
	send(`{"op":"threshold","on":true}`)
	if got := Threshold(100, 1); got != 1 {
		t.Errorf("Threshold after the threshold request = %d, want the small size 1", got)
	}
	send(`{"op":"threshold","on":false}`)
	if got := Threshold(100, 1); got != 100 {
		t.Errorf("Threshold after the request that turns the small thresholds off = %d, want 100", got)
	}

	if started.returned.Load() {
		t.Fatalf("Start returned %v before the resume request", started.err)
	}
	send(`{"op":"resume"}`)
	if err := started.wait(); err != nil {
		t.Fatalf("Start returned %v after the resume request, want nil", err)
	}
	if got := send(`{"op":"scene","name":"split"}`); got["count"] != 2.0 {
		t.Errorf("after resume, scene count = %v, want 2", got["count"])
	}
}

func TestDMLChunkRowsAndRegisterHold(t *testing.T) {
	keepState(t)
	if got := DMLChunkRows(500, 4); got != 500 {
		t.Fatalf("DMLChunkRows default = %d, want 500", got)
	}
	SetSmallThresholds(true)
	if got := DMLChunkRows(500, 4); got != 4 {
		t.Fatalf("DMLChunkRows with small thresholds = %d, want 4", got)
	}
	SetDMLChunkRows(2)
	if got := DMLChunkRows(500, 4); got != 2 {
		t.Fatalf("DMLChunkRows with override = %d, want 2", got)
	}
	SetDMLChunkRows(0)
	if got := DMLChunkRows(500, 4); got != 4 {
		t.Fatalf("DMLChunkRows after clearing override = %d, want 4", got)
	}
	SetSmallThresholds(false)
	if got := DMLChunkRows(500, 4); got != 500 {
		t.Fatalf("DMLChunkRows after clearing small thresholds = %d, want 500", got)
	}
	SetFault(Disk, DMLJobRegisterHold, true)
	if !Fault(Disk, DMLJobRegisterHold) {
		t.Fatal("DMLJobRegisterHold did not turn on")
	}
}

func TestHistoryOverrides(t *testing.T) {
	keepState(t)
	if got := HistoryWindow(330 * time.Second); got != 330*time.Second {
		t.Fatalf("HistoryWindow default = %s, want 330s", got)
	}
	if got := HistoryPoolCap(16 << 20); got != 16<<20 {
		t.Fatalf("HistoryPoolCap default = %d, want 16 MiB", got)
	}
	SetHistoryWindow(500 * time.Millisecond)
	SetHistoryPoolCap(64 << 10)
	if got := HistoryWindow(330 * time.Second); got != 500*time.Millisecond {
		t.Fatalf("HistoryWindow override = %s, want 500ms", got)
	}
	if got := HistoryPoolCap(16 << 20); got != 64<<10 {
		t.Fatalf("HistoryPoolCap override = %d, want 64 KiB", got)
	}
	SetHistoryWindow(-1)
	SetHistoryPoolCap(0)
	if got := HistoryWindow(330 * time.Second); got != 330*time.Second {
		t.Fatalf("HistoryWindow after clear = %s, want 330s", got)
	}
	if got := HistoryPoolCap(16 << 20); got != 16<<20 {
		t.Fatalf("HistoryPoolCap after clear = %d, want 16 MiB", got)
	}
}

func TestClonePinnedControlOp(t *testing.T) {
	resp := handle([]byte(`{"op":"clone_pinned"}`), func() {})
	if resp.Error == "" {
		t.Fatalf("clone_pinned without reader unexpectedly succeeded: %+v", resp)
	}
	var pinned atomic.Int64
	remove := OnClonePinnedBytes(pinned.Load)
	defer remove()

	resp0 := handle([]byte(`{"op":"clone_pinned"}`), func() {})
	if resp0.Error != "" || resp0.PinnedCloneBytes == nil || *resp0.PinnedCloneBytes != 0 {
		t.Fatalf("clone_pinned(0) = %+v, want pinned_clone_bytes=0", resp0)
	}
	pinned.Store(4096)
	resp1 := handle([]byte(`{"op":"clone_pinned"}`), func() {})
	if resp1.Error != "" || resp1.PinnedCloneBytes == nil || *resp1.PinnedCloneBytes != 4096 {
		t.Fatalf("clone_pinned(4096) = %+v, want pinned_clone_bytes=4096", resp1)
	}
	remove()
	respAfter := handle([]byte(`{"op":"clone_pinned"}`), func() {})
	if respAfter.Error == "" {
		t.Fatalf("clone_pinned after remove unexpectedly succeeded: %+v", respAfter)
	}
}

// TestTheProcessResumesOnlyAfterTheAnswerToResume gives serve a pipe, which
// passes the bytes of a write only to a read. So serve waits in the write of
// its answer until the test reads it, and the test sees whether the process
// has resumed at that moment. A process that resumes before the answer can
// end at once and close the connection, and the test that drives it then
// gets no answer.
func TestTheProcessResumesOnlyAfterTheAnswerToResume(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		test, port := net.Pipe()
		// When the test fails, the close ends the write in which serve waits.
		defer func() {
			if err := test.Close(); err != nil {
				t.Errorf("close the connection: %v", err)
			}
		}()
		resumed := make(chan struct{})
		ended := make(chan error, 1)
		go func() { ended <- serve(port, resumed) }()

		if _, err := test.Write([]byte(`{"op":"resume"}` + "\n")); err != nil {
			t.Fatalf("send the resume request: %v", err)
		}
		// Every other goroutine of the bubble waits now: serve waits in the
		// write of the answer.
		synctest.Wait()
		select {
		case <-resumed:
			t.Fatal("the process resumed before the test read the answer to the resume request")
		default:
		}

		answer, err := bufio.NewReader(test).ReadString('\n')
		if err != nil || answer != "{}\n" {
			t.Fatalf("the answer to the resume request is %q with the error %v, want {}", answer, err)
		}
		synctest.Wait()
		select {
		case <-resumed:
		default:
			t.Error("the process did not resume after the answer to the resume request")
		}

		if err := test.Close(); err != nil {
			t.Fatalf("close the connection: %v", err)
		}
		if err := <-ended; !errors.Is(err, errClosed) {
			t.Errorf("serve returned %v after the test closed the connection, want %v", err, errClosed)
		}
	})
}

// TestStallsGoOnOnlyAfterTheAnswer gives serve a pipe, as
// TestTheProcessResumesOnlyAfterTheAnswerToResume does. So serve waits in
// the write of its answer to the fault request and to the pass request until
// the test reads it, and the test sees whether a stall has gone on at that
// moment. A stall that goes on before the answer can let the process end at
// once and close the connection, and the test that drives it then gets no
// answer.
func TestStallsGoOnOnlyAfterTheAnswer(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{"open": PortDiskFault})
	for _, req := range []string{
		`{"op":"fault","kind":"disk","name":"open","on":false}`,
		`{"op":"pass","kind":"disk","name":"open"}`,
	} {
		synctest.Test(t, func(t *testing.T) {
			test, port := net.Pipe()
			// When the test fails, the close ends the write in which serve
			// waits.
			defer func() {
				if err := test.Close(); err != nil && !errors.Is(err, io.ErrClosedPipe) {
					t.Errorf("close the connection: %v", err)
				}
			}()
			resumed := make(chan struct{})
			ended := make(chan error, 1)
			go func() { ended <- serve(port, resumed) }()
			r := bufio.NewReader(test)
			send := func(req string) {
				t.Helper()
				if _, err := test.Write([]byte(req + "\n")); err != nil {
					t.Fatalf("send %s: %v", req, err)
				}
			}
			read := func(req string) string {
				t.Helper()
				answer, err := r.ReadString('\n')
				if err != nil {
					t.Fatalf("read the answer to %s: %v", req, err)
				}
				return answer
			}

			on := `{"op":"fault","kind":"disk","name":"open","on":true}`
			send(on)
			if a := read(on); a != "{}\n" {
				t.Fatalf("the answer to %s is %q, want {}", on, a)
			}
			done := make(chan struct{})
			go func() {
				Stall(Disk, "open")
				close(done)
			}()
			synctest.Wait()

			send(req)
			// Every other goroutine of the bubble waits now: serve waits in
			// the write of the answer.
			synctest.Wait()
			select {
			case <-done:
				t.Fatalf("the stall went on before the test read the answer to %s", req)
			default:
			}
			if a := read(req); a == "" || strings.Contains(a, "error") {
				t.Fatalf("the answer to %s is %q", req, a)
			}
			synctest.Wait()
			select {
			case <-done:
			default:
				t.Errorf("the stall did not go on after the answer to %s", req)
			}

			if err := test.Close(); err != nil {
				t.Fatalf("close the connection: %v", err)
			}
			if err := <-ended; !errors.Is(err, errClosed) {
				t.Errorf("serve returned %v after the test closed the connection, want %v", err, errClosed)
			}
			<-done
		})
	}
}

func TestBadRequestsGetAnError(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{"slow": PortClockFault, OsClock: PortClockFault, "skip": PortDefect, "split": PortScene})
	for _, req := range []string{
		`not json`,
		`{"op":"ports","extra":1}`,
		`{"op":"reset"}`,
		`{"op":"fault","kind":"memory","name":"n","on":true}`,
		`{"op":"fault","kind":"disk","on":true}`,
		`{"op":"defect","on":true}`,
		`{"op":"scene"}`,
		`{"op":"fault","kind":"disk","name":"sycn","on":true}`,
		`{"op":"fault","kind":"disk","name":"slow","on":true}`,
		`{"op":"fault","kind":"network","name":"skip","on":true}`,
		`{"op":"defect","name":"skpi","on":true}`,
		`{"op":"defect","name":"split","on":true}`,
		`{"op":"scene","name":"splti"}`,
		`{"op":"scene","name":"skip"}`,
		`{"op":"pass","kind":"memory","name":"slow"}`,
		`{"op":"pass","kind":"clock"}`,
		`{"op":"pass","kind":"clock","name":"sloow"}`,
		`{"op":"pass","kind":"disk","name":"slow"}`,
		`{"op":"pass","kind":"clock","name":"slow"}`,
		`{"op":"stalled","kind":"memory","name":"slow"}`,
		`{"op":"stalled","kind":"clock"}`,
		`{"op":"stalled","kind":"clock","name":"sloow"}`,
		`{"op":"stalled","kind":"disk","name":"slow"}`,
		`{"op":"stalled","kind":"clock","name":"slow","count":-1}`,
		`{"op":"clock","set":"2100-01-01T00:00:00Z"}`,
		`{"op":"clock","name":"os_clcok","set":"2100-01-01T00:00:00Z"}`,
		`{"op":"clock","name":"slow","set":"2100-01-01T00:00:00Z"}`,
		`{"op":"clock","name":"skip","set":"2100-01-01T00:00:00Z"}`,
		`{"op":"clock","name":"os_clock"}`,
		`{"op":"clock","name":"os_clock","set":"2100-01-01T00:00:00Z","advance":"1s"}`,
		`{"op":"clock","name":"os_clock","set":"2100-01-01 00:00:00"}`,
		`{"op":"clock","name":"os_clock","advance":"5 minutes"}`,
		`{"op":"clock","name":"os_clock","advance":"0s"}`,
		`{"op":"clock","name":"os_clock","advance":"-1s"}`,
		`{"op":"clock","name":"os_clock","advance":"1s"}`,
		`{"op":"fault","kind":"clock","name":"os_clock","on":true}`,
		`{"op":"stalled","kind":"clock","name":"os_clock"}`,
	} {
		resp := handle([]byte(req), func() { t.Errorf("%s resumed the process", req) })
		if resp.Error == "" {
			t.Errorf("%s got no error", req)
		}
	}
	if left := stateLeft(); left != "" {
		t.Errorf("the bad requests changed the state of the ports: %s", left)
	}
}

// The first clock request sets the clock of the operating system, as the
// process reads it, and stops it. Then the clock stands still, and moves
// only to the time that a request sets, or forward by the duration that a
// request advances it.
func TestClockRequestsStopAndMoveTheClock(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{OsClock: PortClockFault})
	// now stands for the time that the operating system gives.
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	if got := OSClock(now); !got.Equal(now) {
		t.Fatalf("OSClock before the first clock request = %s, want the time of the operating system %s", got, now)
	}
	steps := []struct {
		req     string
		want    time.Time
		wantAdv time.Duration
	}{
		{`{"op":"clock","name":"os_clock","set":"2100-01-01T00:00:00Z"}`, time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC), 0},
		{`{"op":"clock","name":"os_clock","advance":"5m0.000000001s"}`, time.Date(2100, 1, 1, 0, 5, 0, 1, time.UTC), 5*time.Minute + time.Nanosecond},
		{`{"op":"clock","name":"os_clock","set":"2099-12-31T23:00:00Z"}`, time.Date(2099, 12, 31, 23, 0, 0, 0, time.UTC), 5*time.Minute + time.Nanosecond},
		{`{"op":"clock","name":"os_clock","advance":"1h"}`, time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC), time.Hour + 5*time.Minute + time.Nanosecond},
	}
	for _, s := range steps {
		resp := handle([]byte(s.req), func() { t.Errorf("%s resumed the process", s.req) })
		if resp.Error != "" || resp.Now != s.want.Format(time.RFC3339Nano) {
			t.Fatalf("%s got %+v, want the time %s", s.req, resp, s.want.Format(time.RFC3339Nano))
		}
		if got := OSMonoAdvance(); got != s.wantAdv {
			t.Fatalf("OSMonoAdvance() after %s = %s, want %s", s.req, got, s.wantAdv)
		}
		now = now.Add(time.Hour)
		if got := OSClock(now); !got.Equal(s.want) {
			t.Fatalf("OSClock an hour after %s = %s, want the clock to stand still at %s", s.req, got, s.want)
		}
	}
	restore := HoldOSClock(time.Date(2101, 1, 1, 0, 0, 0, 0, time.UTC))
	restore()
	if got := OSMonoAdvance(); got != time.Hour+5*time.Minute+time.Nanosecond {
		t.Fatalf("HoldOSClock changed OSMonoAdvance() to %s", got)
	}
	overflow := handle([]byte(`{"op":"clock","name":"os_clock","advance":"2562047h"}`), func() { t.Error("overflow advance resumed the process") })
	if overflow.Error == "" {
		t.Fatal("advance past MaxInt64 succeeded, want an error")
	}
	if got := OSMonoAdvance(); got != time.Hour+5*time.Minute+time.Nanosecond {
		t.Fatalf("failed overflow advance changed OSMonoAdvance() to %s", got)
	}
}

func TestSetOSClockAndAdvanceOSClock(t *testing.T) {
	keepState(t)
	var moves int
	remove := OnOSClockMove(func() { moves++ })
	defer remove()

	if restore, err := AdvanceOSClock(time.Second); err == nil || restore == nil {
		t.Fatalf("AdvanceOSClock before SetOSClock = (nil=%t, %v), want (nil=false, non-nil error)", restore == nil, err)
	} else {
		restore()
	}
	if restore, err := AdvanceOSClock(0); err == nil || restore == nil {
		t.Fatalf("AdvanceOSClock(0) = (nil=%t, %v), want (nil=false, non-nil error)", restore == nil, err)
	} else {
		restore()
	}
	if moves != 0 {
		t.Fatalf("failed AdvanceOSClock triggered %d move callbacks, want 0", moves)
	}

	at := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	restoreSet := SetOSClock(at)
	if moves != 1 || !OSClock(time.Unix(0, 0)).Equal(at) || OSMonoAdvance() != 0 {
		t.Fatalf("after SetOSClock: moves=%d now=%s adv=%s", moves, OSClock(time.Unix(0, 0)), OSMonoAdvance())
	}
	restoreAdv, err := AdvanceOSClock(2 * time.Minute)
	if err != nil {
		t.Fatalf("AdvanceOSClock(2m): %v", err)
	}
	if moves != 2 || !OSClock(time.Unix(0, 0)).Equal(at.Add(2*time.Minute)) || OSMonoAdvance() != 2*time.Minute {
		t.Fatalf("after AdvanceOSClock: moves=%d now=%s adv=%s", moves, OSClock(time.Unix(0, 0)), OSMonoAdvance())
	}
	restoreAdv()
	if !OSClock(time.Unix(0, 0)).Equal(at) || OSMonoAdvance() != 0 {
		t.Fatalf("after restoreAdv: now=%s adv=%s", OSClock(time.Unix(0, 0)), OSMonoAdvance())
	}
	restoreSet()
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	if !OSClock(now).Equal(now) || OSMonoAdvance() != 0 {
		t.Fatalf("after restoreSet: now=%s adv=%s", OSClock(now), OSMonoAdvance())
	}
}

func TestStartWithoutTheVariableDoesNothing(t *testing.T) {
	t.Setenv(ControlEnv, "")
	if err := Start(); err != nil {
		t.Errorf("Start = %v, want nil", err)
	}
}

func TestStartFailsWhenItCannotConnect(t *testing.T) {
	t.Setenv(ControlEnv, filepath.Join(t.TempDir(), "missing.sock"))
	if err := Start(); err == nil || !strings.Contains(err.Error(), "connect to the test control socket") {
		t.Errorf("Start = %v, want an error about the connection", err)
	}
}

func TestStartFailsWhenTheConnectionEndsBeforeResume(t *testing.T) {
	ln := listen(t)
	started := startAsync()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := started.wait(); err == nil || !strings.Contains(err.Error(), "before the resume request") {
		t.Errorf("Start = %v, want an error about the connection that ended", err)
	}
}

func TestStartFailsWhenARequestIsTooLong(t *testing.T) {
	ln := listen(t)
	started := startAsync()
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	// The write waits until Start reads the request or closes the
	// connection, so it runs beside the test. It fails when Start closes the
	// connection first.
	write := testworkers.Start(1, func(int) error {
		_, _ = conn.Write([]byte(strings.Repeat("x", bufio.MaxScanTokenSize+1)))
		return nil
	})
	if err := started.wait(); err == nil || !strings.Contains(err.Error(), "read a request") {
		t.Errorf("Start = %v, want an error about the request", err)
	}
	if err := conn.Close(); err != nil {
		t.Error(err)
	}
	if err := write.Wait(); err != nil {
		t.Error(err)
	}
}

// TestAnUnknownNameGetsAnErrorThatNamesTheKnownNames checks the error of a
// request with a name that is not in the list. It names the names of the
// port, so that the author of the test sees the right spelling.
func TestAnUnknownNameGetsAnErrorThatNamesTheKnownNames(t *testing.T) {
	useNames(t, map[string]PortKind{"skip": PortDefect, "drop": PortDefect})
	resp := handle([]byte(`{"op":"defect","name":"skpi","on":true}`), func() { t.Error("the request resumed the process") })
	if want := `the defect "skpi" is not in the list of names; the names are drop, skip`; resp.Error != want {
		t.Errorf("the error is %q, want %q", resp.Error, want)
	}
	if resp.Reason != "unknown_name" || resp.Metadata["port"] != "defect" || resp.Metadata["name"] != "skpi" || len(resp.Metadata) != 2 {
		t.Errorf("defect response reason=%q metadata=%v, want reason=%q metadata={port:defect name:skpi}", resp.Reason, resp.Metadata, "unknown_name")
	}
	resp = handle([]byte(`{"op":"scene","name":"split"}`), func() { t.Error("the request resumed the process") })
	if want := `the scene "split" is not in the list of names; that port takes no name`; resp.Error != want {
		t.Errorf("the error is %q, want %q", resp.Error, want)
	}
	if resp.Reason != "unknown_name" || resp.Metadata["port"] != "scene" || resp.Metadata["name"] != "split" || len(resp.Metadata) != 2 {
		t.Errorf("scene response reason=%q metadata=%v, want reason=%q metadata={port:scene name:split}", resp.Reason, resp.Metadata, "unknown_name")
	}
	resp = handle([]byte(`{"op":"fault","kind":"disk","name":"nope","on":true}`), func() { t.Error("the request resumed the process") })
	if resp.Reason != "unknown_name" || resp.Metadata["port"] != "fault" || resp.Metadata["kind"] != "disk" || resp.Metadata["name"] != "nope" || len(resp.Metadata) != 3 {
		t.Errorf("fault response reason=%q metadata=%v, want reason=%q metadata={port:fault kind:disk name:nope}", resp.Reason, resp.Metadata, "unknown_name")
	}
	resp = handle([]byte(`{"op":"clock","name":"nope","set":"2026-01-01T00:00:00Z"}`), func() { t.Error("the request resumed the process") })
	if resp.Reason != "unknown_name" || resp.Metadata["port"] != "fault" || resp.Metadata["kind"] != "clock" || resp.Metadata["name"] != "nope" || len(resp.Metadata) != 3 {
		t.Errorf("clock response reason=%q metadata=%v, want reason=%q metadata={port:fault kind:clock name:nope}", resp.Reason, resp.Metadata, "unknown_name")
	}
}

// TestACallWithAnUnknownNamePanics checks each function that the code of the
// process calls with a name. A name that is not in the list is a defect in
// that code, so the function stops the process. So is a call of SetFault for
// the clock of the operating system, which only the clock request sets.
func TestACallWithAnUnknownNamePanics(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{"slow": PortClockFault, OsClock: PortClockFault, "skip": PortDefect, "split": PortScene})
	for name, call := range map[string]func(){
		"Fault with an unknown name":                    func() { Fault(Clock, "slwo") },
		"Fault of another kind":                         func() { Fault(Disk, "slow") },
		"Scene with an unknown name":                    func() { Scene("splti") },
		"SceneCount of a defect":                        func() { SceneCount("skip") },
		"Defect with an unknown name":                   func() { Defect("skpi") },
		"SetDefect with a scene":                        func() { SetDefect("split", true) },
		"SetFault with an unknown name":                 func() { SetFault(Clock, "slwo", true) },
		"Stalled of another kind":                       func() { Stalled(Disk, "slow") },
		"SetFault of the clock of the operating system": func() { SetFault(Clock, OsClock, true) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Error("the call did not panic")
				}
			}()
			call()
		})
	}
	// The names of the list do not panic.
	Fault(Clock, "slow")
	Scene("split")
	Defect("skip")
	SetDefect("skip", false)
	SetFault(Clock, "slow", false)
	Stalled(Clock, "slow")
}

// SetFault turns a fault on and off for a test that runs the code of the DB
// in its own process, as the fault request does. Stalled counts the
// goroutines that stall at the point at once, also when none stalls.
func TestSetFaultHoldsAStallAndStalledCountsIt(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{"open": PortDiskFault})
	// A test that ran before can have ended a control connection, after
	// which no stall waits. This test runs as a process without one.
	mu.Lock()
	before := released
	mu.Unlock()
	setReleased(false)
	t.Cleanup(func() { setReleased(before) })
	synctest.Test(t, func(t *testing.T) {
		SetFault(Disk, "open", true)
		if n := Stalled(Disk, "open"); n != 0 {
			t.Fatalf("before the stall, Stalled = %d, want 0", n)
		}
		passed := make(chan struct{})
		go func() {
			Stall(Disk, "open")
			close(passed)
		}()
		synctest.Wait()
		if n := Stalled(Disk, "open"); n != 1 {
			t.Fatalf("while a goroutine stalls, Stalled = %d, want 1", n)
		}
		SetFault(Disk, "open", false)
		<-passed
		if n := Stalled(Disk, "open"); n != 0 {
			t.Errorf("after the fault went off, Stalled = %d, want 0", n)
		}
	})
}

// A stall waits while its fault is on, and ends when the test turns the
// fault off, or when the control connection ends.
func TestStallWaitsWhileTheFaultIsOn(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{"open": PortDiskFault, "other": PortDiskFault})
	synctest.Test(t, func(t *testing.T) {
		test, port := net.Pipe()
		resumed := make(chan struct{})
		ended := make(chan error, 1)
		go func() { ended <- serve(port, resumed) }()
		r := bufio.NewReader(test)
		send := func(req string) {
			t.Helper()
			if _, err := test.Write([]byte(req + "\n")); err != nil {
				t.Fatalf("send %s: %v", req, err)
			}
			if answer, err := r.ReadString('\n'); err != nil || answer != "{}\n" {
				t.Fatalf("the answer to %s is %q with the error %v, want {}", req, answer, err)
			}
		}
		stalled := func() chan struct{} {
			done := make(chan struct{})
			go func() {
				Stall(Disk, "open")
				close(done)
			}()
			synctest.Wait()
			return done
		}
		isDone := func(done chan struct{}) bool {
			select {
			case <-done:
				return true
			default:
				return false
			}
		}

		if done := stalled(); !isDone(done) {
			t.Fatal("a stall waited while its fault was off")
		}
		send(`{"op":"fault","kind":"disk","name":"open","on":true}`)
		done := stalled()
		if isDone(done) {
			t.Fatal("a stall ended while its fault was on")
		}
		send(`{"op":"fault","kind":"disk","name":"other","on":true}`)
		synctest.Wait()
		if isDone(done) {
			t.Fatal("a stall ended when another fault changed")
		}
		send(`{"op":"fault","kind":"disk","name":"open","on":false}`)
		synctest.Wait()
		if !isDone(done) {
			t.Fatal("a stall waited after the test turned its fault off")
		}

		send(`{"op":"fault","kind":"disk","name":"open","on":true}`)
		done = stalled()
		if err := test.Close(); err != nil {
			t.Fatalf("close the connection: %v", err)
		}
		if err := <-ended; !errors.Is(err, errClosed) {
			t.Errorf("serve returned %v after the test closed the connection, want %v", err, errClosed)
		}
		synctest.Wait()
		if !isDone(done) {
			t.Error("a stall waited after the control connection ended")
		}
	})
}

func TestStallContextUnblocksOnCancel(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{"open": PortDiskFault})
	mu.Lock()
	before := released
	mu.Unlock()
	setReleased(false)
	t.Cleanup(func() { setReleased(before) })
	synctest.Test(t, func(t *testing.T) {
		isDone := func(done chan struct{}) bool {
			select {
			case <-done:
				return true
			default:
				return false
			}
		}

		// Fault off returns immediately and does not increment stalled.
		offDone := make(chan struct{})
		go func() {
			StallContext(t.Context(), Disk, "open")
			close(offDone)
		}()
		synctest.Wait()
		if !isDone(offDone) {
			t.Fatal("StallContext waited while its fault was off")
		}
		if n := Stalled(Disk, "open"); n != 0 {
			t.Fatalf("Stalled with fault off = %d, want 0", n)
		}

		SetFault(Disk, "open", true)

		// Fault on waits until ctx is canceled even while the fault stays on,
		// and Stalled returns to 0 once canceled.
		ctx, cancel := context.WithCancel(t.Context())
		onDone := make(chan struct{})
		go func() {
			StallContext(ctx, Disk, "open")
			close(onDone)
		}()
		synctest.Wait()
		if isDone(onDone) {
			t.Fatal("StallContext returned while its fault was on and ctx was active")
		}
		if n := Stalled(Disk, "open"); n != 1 {
			t.Fatalf("Stalled while waiting in StallContext = %d, want 1", n)
		}
		cancel()
		synctest.Wait()
		if !isDone(onDone) {
			t.Fatal("StallContext did not unblock after ctx was canceled")
		}
		if n := Stalled(Disk, "open"); n != 0 {
			t.Fatalf("Stalled after ctx cancel = %d, want 0", n)
		}

		// Already-canceled ctx with fault on returns immediately without stalling.
		canceledDone := make(chan struct{})
		go func() {
			StallContext(ctx, Disk, "open")
			close(canceledDone)
		}()
		synctest.Wait()
		if !isDone(canceledDone) {
			t.Fatal("StallContext waited with an already-canceled ctx")
		}
		if n := Stalled(Disk, "open"); n != 0 {
			t.Fatalf("Stalled with already-canceled ctx = %d, want 0", n)
		}

		SetFault(Disk, "open", false)
	})
}

// The stalled request answers when a goroutine stalls at the point of its
// fault, with the number of the goroutines that stall there. With a count,
// it answers when that number of goroutines stall there.
func TestStalledAnswersWhenAGoroutineStalls(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{"open": PortDiskFault})
	synctest.Test(t, func(t *testing.T) {
		test, port := net.Pipe()
		resumed := make(chan struct{})
		ended := make(chan error, 1)
		go func() { ended <- serve(port, resumed) }()
		r := bufio.NewReader(test)
		answers := make(chan string, 1)
		send := func(req string) {
			t.Helper()
			if _, err := test.Write([]byte(req + "\n")); err != nil {
				t.Fatalf("send %s: %v", req, err)
			}
			go func() {
				answer, err := r.ReadString('\n')
				if err != nil {
					answer = err.Error()
				}
				answers <- answer
			}()
			synctest.Wait()
		}
		answer := func() string {
			t.Helper()
			select {
			case a := <-answers:
				return a
			default:
				return ""
			}
		}
		stall := func() chan struct{} {
			done := make(chan struct{})
			go func() {
				Stall(Disk, "open")
				close(done)
			}()
			synctest.Wait()
			return done
		}

		send(`{"op":"fault","kind":"disk","name":"open","on":true}`)
		if a := answer(); a != "{}\n" {
			t.Fatalf("the answer to the fault request is %q, want {}", a)
		}
		send(`{"op":"stalled","kind":"disk","name":"open"}`)
		if a := answer(); a != "" {
			t.Fatalf("the stalled request got the answer %q while no goroutine stalled", a)
		}
		first := stall()
		if a := answer(); a != `{"count":1}`+"\n" {
			t.Fatalf("the answer to the stalled request after a stall is %q, want {\"count\":1}", a)
		}
		second := stall()
		send(`{"op":"stalled","kind":"disk","name":"open"}`)
		if a := answer(); a != `{"count":2}`+"\n" {
			t.Fatalf("the answer to the stalled request with two stalls is %q, want {\"count\":2}", a)
		}
		send(`{"op":"stalled","kind":"disk","name":"open","count":3}`)
		if a := answer(); a != "" {
			t.Fatalf("the stalled request with the count 3 got the answer %q while two goroutines stalled", a)
		}
		third := stall()
		if a := answer(); a != `{"count":3}`+"\n" {
			t.Fatalf("the answer to the stalled request with the count 3 after a third stall is %q, want {\"count\":3}", a)
		}
		send(`{"op":"fault","kind":"disk","name":"open","on":false}`)
		if a := answer(); a != "{}\n" {
			t.Fatalf("the answer to the fault request is %q, want {}", a)
		}
		<-first
		<-second
		<-third
		if err := test.Close(); err != nil {
			t.Fatalf("close the connection: %v", err)
		}
		if err := <-ended; !errors.Is(err, errClosed) {
			t.Errorf("serve returned %v after the test closed the connection, want %v", err, errClosed)
		}
	})
}

// The pass request lets the goroutines that stall at the point go on, with
// their number, and leaves the fault on. A goroutine that comes to the point
// again stalls there again, and the stalled request waits for it. A pass
// request when no goroutine stalls gets an error.
func TestPassLetsTheStalledGoroutinesGoOnAndKeepsTheFaultOn(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{"open": PortDiskFault})
	synctest.Test(t, func(t *testing.T) {
		test, port := net.Pipe()
		resumed := make(chan struct{})
		ended := make(chan error, 1)
		go func() { ended <- serve(port, resumed) }()
		r := bufio.NewReader(test)
		answers := make(chan string, 1)
		send := func(req string) {
			t.Helper()
			if _, err := test.Write([]byte(req + "\n")); err != nil {
				t.Fatalf("send %s: %v", req, err)
			}
			go func() {
				answer, err := r.ReadString('\n')
				if err != nil {
					answer = err.Error()
				}
				answers <- answer
			}()
			synctest.Wait()
		}
		answer := func() string {
			t.Helper()
			select {
			case a := <-answers:
				return a
			default:
				return ""
			}
		}

		send(`{"op":"fault","kind":"disk","name":"open","on":true}`)
		if a := answer(); a != "{}\n" {
			t.Fatalf("the answer to the fault request is %q, want {}", a)
		}
		// The loop stalls at the point in each of its two turns, and then
		// tells the turn that passed.
		turns := make(chan int)
		go func() {
			for i := range 2 {
				Stall(Disk, "open")
				turns <- i
			}
			close(turns)
		}()
		synctest.Wait()
		send(`{"op":"pass","kind":"disk","name":"open"}`)
		if a := answer(); a != `{"count":1}`+"\n" {
			t.Fatalf("the answer to the pass request is %q, want {\"count\":1}", a)
		}
		send(`{"op":"stalled","kind":"disk","name":"open"}`)
		if a := answer(); a != "" {
			t.Fatalf("the stalled request got the answer %q after the pass, while no goroutine stalled", a)
		}
		if turn := <-turns; turn != 0 {
			t.Fatalf("the turn %d passed first, want 0", turn)
		}
		synctest.Wait()
		if a := answer(); a != `{"count":1}`+"\n" {
			t.Fatalf("the answer to the stalled request after the next stall is %q, want {\"count\":1}", a)
		}
		send(`{"op":"pass","kind":"disk","name":"open"}`)
		if a := answer(); a != `{"count":1}`+"\n" {
			t.Fatalf("the answer to the second pass request is %q, want {\"count\":1}", a)
		}
		if turn := <-turns; turn != 1 {
			t.Fatalf("the turn %d passed second, want 1", turn)
		}
		if _, more := <-turns; more {
			t.Fatal("the loop went on after its two turns")
		}
		send(`{"op":"pass","kind":"disk","name":"open"}`)
		if a := answer(); !strings.Contains(a, `"error"`) {
			t.Fatalf("the answer to a pass request with no stall is %q, want an error", a)
		}
		send(`{"op":"fault","kind":"disk","name":"open","on":false}`)
		if a := answer(); a != "{}\n" {
			t.Fatalf("the answer to the fault request is %q, want {}", a)
		}
		if err := test.Close(); err != nil {
			t.Fatalf("close the connection: %v", err)
		}
		if err := <-ended; !errors.Is(err, errClosed) {
			t.Errorf("serve returned %v after the test closed the connection, want %v", err, errClosed)
		}
	})
}

// Each clock request that moves the clock of the operating system calls the
// functions of OnOSClockMove after the move, until they are removed. A
// request that fails moves nothing, and calls none.
func TestAMoveOfTheClockCallsTheFunctionsOfOnOSClockMove(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{OsClock: PortClockFault})
	var seen []time.Time
	remove := OnOSClockMove(func() { seen = append(seen, OSClock(time.Time{})) })
	set := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, req := range []string{
		`{"op":"clock","name":"os_clock","set":"2100-01-01T00:00:00Z"}`,
		`{"op":"clock","name":"os_clock","advance":"-1s"}`,
		`{"op":"clock","name":"os_clock","advance":"1h"}`,
	} {
		handle([]byte(req), func() { t.Errorf("%s resumed the process", req) })
	}
	if want := []time.Time{set, set.Add(time.Hour)}; !slices.Equal(seen, want) {
		t.Fatalf("the function saw the clock at %v, want %v: once after each move, at the time after it", seen, want)
	}
	remove()
	handle([]byte(`{"op":"clock","name":"os_clock","advance":"1h"}`), func() { t.Error("the clock request resumed the process") })
	if len(seen) != 2 {
		t.Errorf("a removed function was called at a move, and saw the clock at %v", seen[2:])
	}
}

// Hold counts a waiter that does not wait as a stall, while the fault of its
// point is on, and calls its function wake when a stall would go on: at the
// answer to a pass request, which leaves the fault on, and when the fault
// goes off. With the fault off, it counts nothing.
func TestHoldCountsAStallAndWakesItWhenItGoesOn(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{"turn": PortClockFault})
	mu.Lock()
	before := released
	mu.Unlock()
	setReleased(false)
	t.Cleanup(func() { setReleased(before) })
	woken := 0
	wake := func() { woken++ }
	if Hold(Clock, "turn", wake) {
		t.Fatal("Hold = true with the fault off")
	}
	SetFault(Clock, "turn", true)
	if !Hold(Clock, "turn", wake) {
		t.Fatal("Hold = false with the fault on")
	}
	if n := Stalled(Clock, "turn"); n != 1 || woken != 0 {
		t.Fatalf("after Hold, Stalled = %d and wake ran %d times, want 1 stall and no wake", n, woken)
	}
	if resp := handle([]byte(`{"op":"pass","kind":"clock","name":"turn"}`), func() {}); resp.Count == nil || *resp.Count != 1 {
		t.Fatalf("the pass request got %+v, want the count 1", resp)
	}
	if woken != 0 {
		t.Fatal("the hold went on before the answer to the pass request")
	}
	answered()
	if n := Stalled(Clock, "turn"); n != 0 || woken != 1 {
		t.Fatalf("after the answer to the pass request, Stalled = %d and wake ran %d times, want no stall and one wake", n, woken)
	}
	if !Hold(Clock, "turn", wake) {
		t.Fatal("Hold = false after the pass request, which leaves the fault on")
	}
	SetFault(Clock, "turn", false)
	if n := Stalled(Clock, "turn"); n != 0 || woken != 2 {
		t.Fatalf("after the fault went off, Stalled = %d and wake ran %d times, want no stall and two wakes", n, woken)
	}
}

func TestScenesBatchOp(t *testing.T) {
	keepState(t)
	useNames(t, map[string]PortKind{"scene_a": PortScene, "scene_b": PortScene})
	Scene("scene_a")
	Scene("scene_a")
	Scene("scene_b")

	resp := handle([]byte(`{"op":"scenes","names":["scene_a","scene_b"]}`), func() { t.Error("scenes op resumed the process") })
	if resp.Error != "" {
		t.Fatalf("scenes op error: %s", resp.Error)
	}
	if len(resp.Scenes) != 2 || resp.Scenes["scene_a"] != 2 || resp.Scenes["scene_b"] != 1 {
		t.Fatalf("scenes reply = %v, want scene_a=2 scene_b=1", resp.Scenes)
	}
	for _, bad := range []string{
		`{"op":"scenes"}`,
		`{"op":"scenes","names":[""]}`,
		`{"op":"scenes","names":["scene_a","unknown"]}`,
	} {
		if r := handle([]byte(bad), func() {}); r.Error == "" {
			t.Errorf("%s succeeded, want error", bad)
		}
	}
}
