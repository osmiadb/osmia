package conformance

import (
	"bufio"
	"net"
	"net/http"
	"slices"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	osmiav1 "github.com/osmiadb/osmia/api/go/osmia/v1"

	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// stopWaitPatience is how long the test waits for osmia to exit after the
// limit of the wait has passed. The clock fault makes the limit pass at once,
// so this is far shorter than the limit itself.
const stopWaitPatience = 10 * time.Second

func TestStopWaitClosesTheRequestsInProgressAfterTheLimit(t *testing.T) {
	parallel(t)
	ln, path := listenControl(t)
	p := startOsmiaTest(t, []string{"--in-memory", "--listen", listenAnyPort}, []string{controlEnv + "=" + path})
	conn := acceptFrom(t, ln, p)
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	r := bufio.NewScanner(conn)
	for _, req := range []string{`{"op":"fault","kind":"clock","name":"stop_wait","on":true}`, `{"op":"resume"}`} {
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
	addr := p.awaitStarted(t)

	var d net.Dialer
	held, err := d.DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatalf("connect to %s: %v", addr, err)
	}
	t.Cleanup(func() {
		if err := held.Close(); err != nil {
			t.Error(err)
		}
	})
	if _, err := held.Write([]byte(shutdownHeldRequest)); err != nil {
		t.Fatalf("send the head of a request: %v", err)
	}
	br := bufio.NewReader(held)
	res, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read the answer to the head of the request: %v", err)
	}
	if err := res.Body.Close(); err != nil {
		t.Fatalf("close the body of the answer to the head of the request: %v", err)
	}
	if res.StatusCode != http.StatusContinue {
		t.Fatalf("the answer to the head of the request is %d, want 100", res.StatusCode)
	}

	// The test never sends the body, so the request stays in progress.
	if err := p.proc.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM to osmia: %v", err)
	}
	if !p.exitsWithin(stopWaitPatience) {
		t.Fatalf("osmia did not exit within %s after the limit of the wait passed", stopWaitPatience)
	}
	if code := p.wait(t); code != 0 {
		t.Errorf("osmia exited with %d after the limit of the wait, want 0", code)
	}
	if res, err := http.ReadResponse(br, nil); err == nil {
		if cerr := res.Body.Close(); cerr != nil {
			t.Errorf("close unexpected response body: %v", cerr)
		}
		t.Errorf("the request in progress got the response %d, want a closed connection", res.StatusCode)
	}
	var events []any
	for _, l := range p.logLines() {
		events = append(events, l.fields["event"])
	}
	i := slices.Index(events, any("server_stopping"))
	if i < 0 || !slices.Equal(events[i:], []any{"server_stopping", "server_stopped"}) {
		t.Errorf("the log ends with the events %q, want server_stopping and then server_stopped", events)
	}
}

// startStopTest starts the test-only osmia binary for the configuration cf,
// as startControlledIn does, and keeps the data directory of
// configSingleNode in the server. It returns the server, and the function
// that sends a request on the control connection.
func startStopTest(t *testing.T, cf configuration) (*osmiaServer, func(req string)) {
	t.Helper()
	args := []string{"--listen", listenAnyPort}
	dir := ""
	switch cf {
	case configInMemory:
		args = append(args, "--in-memory")
	case configSingleNode:
		dir = t.TempDir()
		args = append(args, "--data-dir", dir)
	case configHighAvailability:
		t.Fatalf("startStopTest has no server for the configuration %q", cf)
	}
	p, control := startControlled(t, args)
	control(`{"op":"resume"}`)
	s := awaitServer(t, p)
	s.dataDir = dir
	return s, control
}

// connectedClient returns a client of the entry point e that sends each
// request on one connection to s. The connection is open when
// connectedClient returns, so it can bring a request after SIGTERM, when the
// server refuses new connections.
func connectedClient(t *testing.T, s *osmiaServer, e entryPoint) *client {
	t.Helper()
	cl := newClientWith(t, s, e, func(tr *http.Transport) { tr.MaxConnsPerHost = 1 })
	if got := cl.getServerInfo(t); got.code != 0 {
		t.Fatalf("GetServerInfo = %v, want its response", got)
	}
	return cl
}

// sigterm sends SIGTERM to the server s, and waits until it wrote the line
// of server_stopping.
func sigterm(t *testing.T, s *osmiaServer) {
	t.Helper()
	if err := s.p.proc.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM to osmia: %v", err)
	}
	s.p.await(t, "the log line of server_stopping", func(lines []outputLine) bool {
		return slices.ContainsFunc(lines, eventLine("server_stopping"))
	})
}

// wantStoppedWith0 fails the test unless the server s exited with 0, and its
// log ends with the lines of server_stopping and server_stopped.
func wantStoppedWith0(t *testing.T, s *osmiaServer) {
	t.Helper()
	if code := s.p.wait(t); code != 0 {
		t.Fatalf("osmia exited with %d after SIGTERM, want 0: %q", code, s.p.logLines())
	}
	var events []any
	for _, l := range s.p.logLines() {
		events = append(events, l.fields["event"])
	}
	if i := slices.Index(events, any("server_stopping")); i < 0 || !slices.Equal(events[i:], []any{"server_stopping", "server_stopped"}) {
		t.Errorf("the log ends with the events %q, want server_stopping and then server_stopped", events)
	}
}

// wantRowsAfterRestart starts the release binary on the data directory of
// the server s, which has exited, and fails the test unless the table t has
// the rows of the ids.
func wantRowsAfterRestart(t *testing.T, s *osmiaServer, e entryPoint, ids ...int64) {
	t.Helper()
	next := startDiskServer(t, []string{"--data-dir", s.dataDir}, nil)
	got, res := newClient(t, next, e).query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM t"})
	if want := int64Rows(ids...); got.code != 0 || !slices.Equal(rowSet(t, res.GetRows()), rowSet(t, want)) {
		t.Errorf("t has the rows %v after a restart (%v), want %v", res.GetRows(), got, want)
	}
	stopDiskServer(t, next)
}

// After SIGTERM, the server refuses each new request, and waits for the
// batch in progress. The batch waits at the hold point of the test-only
// build while the server stops. A new connection is refused. A request on a
// connection that the server accepted before SIGTERM gets
// LEADER_UNAVAILABLE, and does not run. Then the batch in progress goes on,
// commits, and gets its results, and the server exits with 0. A restart of
// the disk server finds the row of the batch, and not the row of the refused
// request.
func TestStopWaitLetsABatchInProgressCommitAndRefusesNewRequests(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:    entryPoints,
		configurations: []configuration{configInMemory, configSingleNode},
		sends:          eachSendMode,
		run: func(t *testing.T, c combination) {
			s, control := startStopTest(t, c.configuration)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			later := connectedClient(t, s, c.entryPoint)
			got, res := heldBatch(t, cl, control, sqlBatch("INSERT INTO t (id) VALUES (1)", "SELECT * FROM t"), func() {
				sigterm(t, s)
				refused := later.executeTx(t, sqlBatch("INSERT INTO t (id) VALUES (2)"))
				if refused.code != connect.CodeUnavailable || refused.reason != "LEADER_UNAVAILABLE" {
					t.Errorf("a batch after SIGTERM on a connection from before = %v, want UNAVAILABLE with the reason LEADER_UNAVAILABLE", refused)
				}
				if connects(t, s.addr) {
					t.Errorf("%s accepts a new connection after the line of server_stopping", s.addr)
				}
				select {
				case <-s.p.exited:
					t.Fatalf("osmia exited with %d before the batch in progress ended", s.p.wait(t))
				default:
				}
			})
			if got.code != 0 || len(res.GetResults()) != 2 {
				t.Fatalf("the batch in progress = %v, want its 2 results", got)
			}
			if rows, want := res.GetResults()[1].GetRows().GetRows(), int64Rows(1); !slices.Equal(rowSet(t, rows), rowSet(t, want)) {
				t.Errorf("the SELECT of the batch in progress returned the rows %v, want %v", rows, want)
			}
			wantStoppedWith0(t, s)
			if c.configuration == configSingleNode {
				wantRowsAfterRestart(t, s, c.entryPoint, 1)
			}
		},
	})
}

// faultStall is the disk fault that makes each sync on the disk block while
// it is on.
const faultStall = "stall"

// A commit that still waits for the Journal when the limit of the wait
// after SIGTERM passes gets COMMIT_RESULT_UNKNOWN, before its connection
// closes. The disk fault holds the sync of the WAL, so the commit waits for
// it. The clock fault makes the limit pass at once. Then the disk goes on,
// the server writes out the WAL, and exits with 0. The Journal had the
// entry, so a restart finds the row: the result was unknown, and the batch
// committed.
//
// The scenario runs only on a disk. With --in-memory, the Journal commits
// each entry when it takes it, so no commit waits for it.
func TestStopWaitAnswersCommitResultUnknownToACommitAtTheLimit(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entryPoints:         entryPoints,
		configurations:      []configuration{configSingleNode},
		configurationReason: "with --in-memory, the Journal commits each entry when it takes it, so no commit waits for it",
		sends:               eachSendMode,
		run: func(t *testing.T, c combination) {
			s, control := startStopTest(t, c.configuration)
			control(`{"op":"fault","kind":"clock","name":"stop_wait","on":true}`)
			cl := newClient(t, s, c.entryPoint)
			cl.execDDL(t, sqlStep("CREATE TABLE t (id INT64, PRIMARY KEY (id))"))
			if got, _ := cl.query(t, &osmiav1.QueryRequest{Sql: "SELECT * FROM t"}); got.code != 0 {
				t.Fatalf("warm-up query after DDL = %v", got)
			}
			control(`{"op":"fault","kind":"disk","name":"` + faultStall + `","on":true}`)
			var (
				res *osmiav1.ExecuteTxResponse
				err error
			)
			calls := testworkers.Start(1, func(int) error {
				res, err = cl.send(t.Context(), sqlBatch("INSERT INTO t (id) VALUES (1)"))
				return nil
			})
			// The only sync after the fault is the sync of the entry of the
			// batch.
			control(`{"op":"stalled","kind":"disk","name":"` + faultStall + `"}`)
			if serr := s.p.proc.Signal(syscall.SIGTERM); serr != nil {
				t.Fatalf("send SIGTERM to osmia: %v", serr)
			}
			if werr := calls.Wait(); werr != nil {
				t.Fatalf("the call of the batch: %v", werr)
			}
			if got := record(t, "ExecuteTx", res, err); got.code != connect.CodeUnknown || got.reason != "COMMIT_RESULT_UNKNOWN" {
				t.Errorf("the batch that waits for the sync at the limit = %v, want UNKNOWN with the reason COMMIT_RESULT_UNKNOWN", got)
			}
			control(`{"op":"fault","kind":"disk","name":"` + faultStall + `","on":false}`)
			wantStoppedWith0(t, s)
			wantRowsAfterRestart(t, s, c.entryPoint, 1)
		},
	})
}
