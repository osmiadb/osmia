package conformance

import (
	"bufio"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"

	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// wantStopLine fails the test unless the process p exited with 1, and its
// last log line is the only line at the level error, with the event want and
// an error that is not empty. It fails the test when p wrote the line of
// server_stopped, because a process that stops itself does not stop in
// order.
func wantStopLine(t *testing.T, p *process, want string) {
	t.Helper()
	if code := p.wait(t); code != 1 {
		t.Fatalf("osmia exited with %d, want 1: %q", code, p.logLines())
	}
	lines := p.logLines()
	var errs []outputLine
	for _, l := range lines {
		if l.fields["level"] == "error" {
			errs = append(errs, l)
		}
		if l.fields["event"] == "server_stopped" {
			t.Errorf("osmia wrote the line of server_stopped when it stopped itself: %s", l.text)
		}
	}
	if len(errs) != 1 || errs[0].fields["event"] != want {
		t.Fatalf("osmia wrote the error lines %q, want 1 line of %s", errs, want)
	}
	if lines[len(lines)-1].text != errs[0].text {
		t.Errorf("the last log line is %s, want the line of %s", lines[len(lines)-1].text, want)
	}
	if e, ok := errs[0].fields["error"].(string); !ok || e == "" {
		t.Errorf("the line of %s has the error %v, want a string that is not empty", want, errs[0].fields["error"])
	}
}

// flipCommittedByte changes the byte in the middle of the first segment of
// the WAL of the data directory dir. The byte is in a committed frame that
// another frame follows, so a crash cannot explain the change.
func flipCommittedByte(t *testing.T, dir string) {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, walDir, "*.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if len(names) == 0 {
		t.Fatalf("the WAL of %s has no segment", dir)
	}
	slices.Sort(names)
	data, err := os.ReadFile(names[0])
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 0x01
	if err := os.WriteFile(names[0], data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// seedDiskWAL starts a disk server on dir, commits n rows into table t, and
// stops it with SIGKILL so committed frames remain in the WAL without a
// shutdown checkpoint.
func seedDiskWAL(t *testing.T, dir string, n int) {
	t.Helper()
	s := startDiskServer(t, []string{"--data-dir", dir}, nil)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, body STRING, PRIMARY KEY (id))"))
	for i := range n {
		cl.batch(t, sqlStep("INSERT INTO t (id, body) VALUES ($p1, $p2)", int64Value(int64(i)), stringValue("payload-"+strings.Repeat("x", 64))))
	}
	if err := s.p.proc.Kill(); err != nil {
		t.Fatalf("kill osmia: %v", err)
	}
	if code := s.p.wait(t); code != -1 {
		t.Fatalf("osmia exited with %d after SIGKILL, want -1", code)
	}
}

// A committed frame of the WAL whose checksum does not match stops the
// server with data_corrupted when it starts. The server does not skip or
// repair the frame, so it stops again at the next start.
func TestStopsWithDataCorruptedWhenACommittedFrameDoesNotMatchItsChecksum(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	seedDiskWAL(t, dir, 30)
	flipCommittedByte(t, dir)
	for i := range 2 {
		p := startOsmia(t, []string{"--listen", listenAnyPort, "--data-dir", dir}, nil)
		wantStopLine(t, p, "data_corrupted")
		if t.Failed() {
			t.Fatalf("start %d", i+1)
		}
	}
}

// A checkpoint at the stop that the server cannot write stops the server
// with write_failed, and not with the exit code 0: the KV Store cannot write
// the files of its flush. The next start builds the state again from the
// WAL, and stops in order.
func TestStopsWithWriteFailedWhenTheCheckpointAtTheStopCannotBeWritten(t *testing.T) {
	parallel(t)
	if os.Geteuid() == 0 {
		t.Skip("the permissions of a directory do not stop root from writing in it")
	}
	dir := t.TempDir()
	const n = 10
	state := filepath.Join(dir, shardsDir, "global", "kv")

	s := startDiskServer(t, []string{"--data-dir", dir}, nil)
	cl := newClient(t, s, entryGRPC)
	cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, body STRING, PRIMARY KEY (id))"))
	if err := os.Chmod(state, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(state, 0o700); err != nil {
			t.Error(err)
		}
	})
	// Commit writes below the periodic checkpoint threshold after chmod so no
	// startup checkpoint can flush them beforehand; stop must hit write_failed.
	for i := range n {
		cl.batch(t, sqlStep("INSERT INTO t (id, body) VALUES ($p1, $p2)", int64Value(int64(i)), stringValue("payload-"+strings.Repeat("x", 64))))
	}
	// stop sends SIGTERM. wantStopLine checks the exit code.
	s.stop(t)
	wantStopLine(t, s.p, "write_failed")
	if t.Failed() {
		return
	}

	if err := os.Chmod(state, 0o700); err != nil {
		t.Fatal(err)
	}
	recovered := startDiskServer(t, []string{"--data-dir", dir}, nil)
	rcl := newClient(t, recovered, entryGRPC)
	got, res := rcl.query(t, &osmiav1.QueryRequest{Sql: "SELECT count(*) FROM t"})
	if got.code != 0 || len(res.GetRows()) != 1 || res.GetRows()[0].GetValues()[0].GetInt64Value() != n {
		t.Errorf("after recovery, SELECT count(*) FROM t = %v rows=%v, want %d", got, res.GetRows(), n)
	}
	stopDiskServer(t, recovered)
}

// A sync on the disk that does not return stops the server with
// write_stalled. The disk fault makes each sync block for ever, and the clock
// fault makes the limit pass at once. The server stalls when it makes the WAL
// in the new data directory.
func TestStopsWithWriteStalledWhenASyncDoesNotReturn(t *testing.T) {
	parallel(t)
	ln, path := listenControl(t)
	p := startOsmiaTest(t, []string{"--listen", listenAnyPort, "--data-dir", t.TempDir()}, []string{controlEnv + "=" + path})
	conn := acceptFrom(t, ln, p)
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	r := bufio.NewScanner(conn)
	for _, req := range []string{
		`{"op":"fault","kind":"disk","name":"stall","on":true}`,
		`{"op":"fault","kind":"clock","name":"disk_stall","on":true}`,
		`{"op":"resume"}`,
	} {
		if _, err := conn.Write([]byte(req + "\n")); err != nil {
			t.Fatalf("send %s: %v", req, err)
		}
		if !r.Scan() {
			t.Fatalf("no response to %s: %v", req, r.Err())
		}
		if r.Text() != "{}" {
			t.Fatalf("the response to %s is %s, want {}", req, r.Text())
		}
	}
	wantStopLine(t, p, "write_stalled")
	if t.Failed() {
		return
	}
}

// A server that stops itself ends each request in progress with its
// connection. The client of a batch in progress gets no answer, so it does
// not know whether the batch committed: a batch sends its commit with its
// request. A batch waits at the hold point of the test-only build. Then the
// directory of the KV Store refuses new files, and another batch writes more
// than the amount of entries after which the server makes a checkpoint, with
// the small thresholds of the test-only build. The flush of the checkpoint
// cannot write its files, so the server stops with write_failed while the
// first batch is in progress.
//
// The scenario runs only on a disk, because the checkpoint writes to the
// disk.
func TestARequestInProgressEndsWithItsConnectionWhenTheServerStopsItself(t *testing.T) {
	parallel(t)
	if os.Geteuid() == 0 {
		t.Skip("the permissions of a directory do not stop root from writing in it")
	}
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: DiskOnly("the server stops itself when it cannot write its checkpoint, which a server with --in-memory does not write"),
		send:   EachSendMode(),
		run: func(t *testing.T, c combination) {
			dir := t.TempDir()
			p, ask := startAsked(t, []string{"--listen", listenAnyPort, "--data-dir", dir})
			ask(`{"op":"threshold","on":true}`)
			ask(`{"op":"resume"}`)
			s := awaitServer(t, p)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, body STRING, PRIMARY KEY (id))"))

			ask(`{"op":"fault","kind":"disk","name":"` + faultBatchHold + `","on":true}`)
			var err error
			calls := testworkers.Start(1, func(int) error {
				_, err = cl.rawTx(t.Context(), sqlBatch("INSERT INTO t (id, body) VALUES (1, 'a')"))
				return nil
			})
			ask(`{"op":"stalled","kind":"disk","name":"` + faultBatchHold + `"}`)

			state := filepath.Join(dir, shardsDir, "global", "kv")
			if err := os.Chmod(state, 0o500); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.Chmod(state, 0o700); err != nil {
					t.Error(err)
				}
			})
			body := markerParameter + strings.Repeat("n", 8<<10)
			big := &osmiav1.ExecuteTxRequest{Steps: []*osmiav1.SqlStep{{Sql: "INSERT INTO t (id, body) VALUES (2, $p1)", Params: paramsOf(stringValue(body))}}}
			// The batch commits, and the server stops after the apply of its
			// entry. So it gets its results, or the end of its connection.
			if _, berr := newClient(t, s, c.entryPoint).send(t.Context(), big); berr != nil {
				if got := outcomeOf(t, "ExecuteTx", nil, berr); got.reason != "" {
					t.Errorf("the batch over the amount of the checkpoint = %v, want its results or the end of its connection", got)
				}
			}
			wantStopLine(t, s.p, "write_failed")

			if werr := calls.Wait(); werr != nil {
				t.Fatalf("the call of the batch in progress: %v", werr)
			}
			if err == nil {
				t.Fatal("the batch in progress got its results after the server stopped itself, want the end of its connection")
			}
			// The server gives each error that it returns a reason, so an
			// error with no reason is the end of the connection.
			if got := outcomeOf(t, "ExecuteTx", nil, err); got.reason != "" {
				t.Errorf("the batch in progress = %v, want the end of its connection, with no answer of the server", got)
			}
		},
	})
}
