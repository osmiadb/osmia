package conformance

import (
	"bufio"
	"net"
	"net/http"
	"slices"
	"syscall"
	"testing"

	"connectrpc.com/connect/v2"
)

// shutdownHeldRequest is the head of a GetServerInfo request over HTTP/JSON,
// whose body is "{}". It asks for 100 Continue, so the server answers 100
// when the handler begins to read the body. The test sends the body later,
// so the request stays in progress until then.
const shutdownHeldRequest = "POST /osmia.v1.DatabaseService/GetServerInfo HTTP/1.1\r\n" +
	"Host: osmia\r\n" +
	"Content-Type: application/json\r\n" +
	"Content-Length: 2\r\n" +
	"Expect: 100-continue\r\n" +
	"\r\n"

func TestShutdownRefusesNewRequestsOnSIGTERM(t *testing.T) {
	parallel(t)
	s := startServer(t)
	var d net.Dialer
	held, err := d.DialContext(t.Context(), "tcp", s.addr)
	if err != nil {
		t.Fatalf("connect to %s: %v", s.addr, err)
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

	if err := s.p.proc.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM to osmia: %v", err)
	}
	s.p.await(t, "the log line of server_stopping", func(lines []outputLine) bool {
		return slices.ContainsFunc(lines, eventLine("server_stopping"))
	})

	// The server refuses a new connection while a request is in progress. It
	// writes no line when it begins to refuse, so the test connects again and
	// again, without a pause, until the server refuses.
	for refused := false; !refused; {
		refused = !connects(t, s.addr)
	}
	for _, e := range entryPoints {
		if got := newClient(t, s, e).getServerInfo(t); got.code != connect.CodeUnavailable {
			t.Errorf("GetServerInfo over %s after SIGTERM = %+v, want UNAVAILABLE", e, got)
		}
	}
	select {
	case <-s.p.exited:
		t.Fatalf("osmia exited with %d before the request in progress ended", s.p.wait(t))
	default:
	}

	// The request in progress still gets its response.
	if _, err := held.Write([]byte("{}")); err != nil {
		t.Fatalf("send the body of the request: %v", err)
	}
	res, err = http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read the response of the request in progress: %v", err)
	}
	if err := res.Body.Close(); err != nil {
		t.Error(err)
	}
	if res.Header.Get("Content-Type") != "application/json" {
		t.Errorf("the response of the request in progress has the Content-Type %q, want application/json", res.Header.Get("Content-Type"))
	}

	if code := s.p.wait(t); code != 0 {
		t.Errorf("osmia exited with %d after SIGTERM, want 0", code)
	}
	var events []any
	for _, l := range s.p.logLines() {
		events = append(events, l.fields["event"])
	}
	i := slices.Index(events, any("server_stopping"))
	if i < 0 || !slices.Equal(events[i:], []any{"server_stopping", "server_stopped"}) {
		t.Errorf("the log ends with the events %q, want server_stopping and then server_stopped", events)
	}
}

func TestShutdownWritesOneErrorLineWhenTheServerDoesNotStart(t *testing.T) {
	parallel(t)
	taken := takenAddress(t)
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"unknown flag", []string{"--in-memory", badFlag}},
		{"port in use", []string{"--in-memory", "--listen", taken}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := startOsmia(t, tc.args, nil)
			if code := p.wait(t); code != 3 {
				t.Errorf("osmia exited with %d, want 3", code)
			}
			lines := p.logLines()
			if len(lines) != 1 {
				t.Fatalf("osmia wrote %d log lines, want 1: %q", len(lines), lines)
			}
			f := lines[0].fields
			if f["level"] != "error" || f["event"] != "startup_failed" {
				t.Errorf("the log line has the level %v and the event %v, want error and startup_failed", f["level"], f["event"])
			}
			if e, ok := f["error"].(string); !ok || e == "" {
				t.Errorf("the line of startup_failed has the error %v, want a string that is not empty", f["error"])
			}
		})
	}
}

func TestShutdownStopsWithExitCode1WhenTheServerFindsADefect(t *testing.T) {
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
	for _, req := range []string{`{"op":"defect","name":"serve_twice","on":true}`, `{"op":"resume"}`} {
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

	if code := p.wait(t); code != 1 {
		t.Errorf("osmia exited with %d, want 1", code)
	}
	lines := p.logLines()
	var bugs []outputLine
	for _, l := range lines {
		if l.fields["level"] == "error" {
			bugs = append(bugs, l)
		}
		if l.fields["event"] == "server_stopping" || l.fields["event"] == "server_stopped" {
			t.Errorf("osmia wrote the line of %v when it stopped itself: %s", l.fields["event"], l.text)
		}
	}
	if len(bugs) != 1 || bugs[0].fields["event"] != "bug_detected" {
		t.Fatalf("osmia wrote the error lines %q, want 1 line of bug_detected", bugs)
	}
	if lines[len(lines)-1].text != bugs[0].text {
		t.Errorf("the last log line is %s, want the line of bug_detected", lines[len(lines)-1].text)
	}
	if e, ok := bugs[0].fields["error"].(string); !ok || e == "" {
		t.Errorf("the line of bug_detected has the error %v, want a string that is not empty", bugs[0].fields["error"])
	}

	// The server does not start again by itself. The server listened before
	// it found the defect, and the line of server_started has its address.
	i := slices.IndexFunc(lines, eventLine("server_started"))
	if i < 0 {
		t.Fatalf("osmia wrote no line of server_started before it stopped itself: %q", lines)
	}
	addr, _ := lines[i].fields["address"].(string)
	if addr == "" {
		t.Fatalf("the line of server_started has no address: %s", lines[i].text)
	}
	if connects(t, addr) {
		t.Errorf("%s accepts connections after osmia stopped", addr)
	}
}

// The server leaves SIGQUIT to the Go runtime. The runtime writes the stacks
// of the goroutines to stderr, and ends the process with the exit code 2. The
// server does not stop in order, so it writes no line of server_stopping.
func TestShutdownLeavesSIGQUITToTheGoRuntime(t *testing.T) {
	parallel(t)
	s := startServer(t)
	if err := s.p.proc.Signal(syscall.SIGQUIT); err != nil {
		t.Fatalf("send SIGQUIT to osmia: %v", err)
	}
	if code := s.p.wait(t); code != 2 {
		t.Fatalf("osmia exited with %d after SIGQUIT, want 2", code)
	}
	if lines := s.p.stderrLines(); len(lines) == 0 || lines[0].text != "SIGQUIT: quit" {
		t.Errorf("osmia wrote %q to stderr after SIGQUIT, want the stacks of the Go runtime", lines)
	}
	for _, l := range s.p.logLines() {
		if e := l.fields["event"]; e == "server_stopping" || e == "server_stopped" {
			t.Errorf("osmia wrote the line of %v after SIGQUIT: %s", e, l.text)
		}
	}
}

// holdBodyRequest sends the head of a request to the server at addr, and waits
// for the answer 100. The request then stays in progress until the test
// sends its body on the connection.
func holdBodyRequest(t *testing.T, addr string) (net.Conn, *bufio.Reader) {
	t.Helper()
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
	return held, br
}

// SIGINT stops the server as SIGTERM does: the server waits for the request
// in progress, and exits with 0.
func TestShutdownTreatsSIGINTAsSIGTERM(t *testing.T) {
	parallel(t)
	s := startServer(t)
	held, br := holdBodyRequest(t, s.addr)
	if err := s.p.proc.Signal(syscall.SIGINT); err != nil {
		t.Fatalf("send SIGINT to osmia: %v", err)
	}
	s.p.await(t, "the log line of server_stopping", func(lines []outputLine) bool {
		return slices.ContainsFunc(lines, eventLine("server_stopping"))
	})
	select {
	case <-s.p.exited:
		t.Fatalf("osmia exited with %d before the request in progress ended", s.p.wait(t))
	default:
	}
	if _, err := held.Write([]byte("{}")); err != nil {
		t.Fatalf("send the body of the request: %v", err)
	}
	res, err := http.ReadResponse(br, nil)
	if err != nil {
		t.Fatalf("read the response of the request in progress: %v", err)
	}
	if err := res.Body.Close(); err != nil {
		t.Error(err)
	}
	if code := s.p.wait(t); code != 0 {
		t.Errorf("osmia exited with %d after SIGINT, want 0", code)
	}
	if !slices.ContainsFunc(s.p.logLines(), eventLine("server_stopped")) {
		t.Errorf("osmia wrote no line of server_stopped after SIGINT: %q", s.p.logLines())
	}
}

// A second SIGTERM or SIGINT during the stop ends the process at once, by
// that signal. The server does not wait for the request in progress.
func TestShutdownEndsAtOnceOnASecondSignal(t *testing.T) {
	parallel(t)
	for _, c := range []struct{ first, second syscall.Signal }{
		{syscall.SIGTERM, syscall.SIGTERM},
		{syscall.SIGINT, syscall.SIGINT},
		{syscall.SIGTERM, syscall.SIGINT},
	} {
		t.Run(c.first.String()+" then "+c.second.String(), func(t *testing.T) {
			s := startServer(t)
			_, br := holdBodyRequest(t, s.addr)
			if err := s.p.proc.Signal(c.first); err != nil {
				t.Fatalf("send %v to osmia: %v", c.first, err)
			}
			s.p.await(t, "the log line of server_stopping", func(lines []outputLine) bool {
				return slices.ContainsFunc(lines, eventLine("server_stopping"))
			})
			if err := s.p.proc.Signal(c.second); err != nil {
				t.Fatalf("send %v to osmia: %v", c.second, err)
			}
			<-s.p.exited
			ws, ok := s.p.state.Sys().(syscall.WaitStatus)
			if !ok || !ws.Signaled() || ws.Signal() != c.second {
				t.Fatalf("osmia ended with %v after a second signal, want the end by %v", s.p.state, c.second)
			}
			if res, err := http.ReadResponse(br, nil); err == nil {
				if cerr := res.Body.Close(); cerr != nil {
					t.Errorf("close unexpected response body: %v", cerr)
				}
				t.Errorf("the request in progress got the response %d, want a closed connection", res.StatusCode)
			}
			if slices.ContainsFunc(s.p.logLines(), eventLine("server_stopped")) {
				t.Errorf("osmia wrote the line of server_stopped after a second signal: %q", s.p.logLines())
			}
		})
	}
}
