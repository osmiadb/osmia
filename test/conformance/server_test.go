package conformance

import (
	"errors"
	"net"
	"slices"
	"syscall"
	"testing"

	"connectrpc.com/connect/v2"
)

// osmiaServer is an osmia server that a test started.
type osmiaServer struct {
	p *process
	// addr is the address on which the server listens.
	addr string
	// dataDir is the data directory of a server that startIn started for
	// the configuration configSingleNode, and args are the arguments after
	// the settings of the configuration. dataDir is "" for any other
	// server.
	dataDir string
	args    []string
}

// listenAnyPort is the value of --listen with the port 0. The operating
// system then chooses the port, and the line of server_started has it. So a
// test does not look for a port that is free.
const listenAnyPort = "127.0.0.1:0"

// startInMemoryServer starts the osmia binary with --in-memory without
// checking for a scenario configuration bypass.
func startInMemoryServer(t *testing.T, args ...string) *osmiaServer {
	t.Helper()
	return awaitServer(t, startOsmia(t, append([]string{"--in-memory", "--listen", listenAnyPort}, args...), nil))
}

// startServer starts the osmia binary with --in-memory, on a port of
// 127.0.0.1 that the operating system chooses, and with args after them.
// Calling startServer directly inside a scenario that declared a configuration
// is flagged by combinationAudit; use startIn(t, c.configuration) instead.
func startServer(t *testing.T, args ...string) *osmiaServer {
	t.Helper()
	recordStartServerCall(t)
	return startInMemoryServer(t, args...)
}

// startIn starts the osmia binary for the configuration cf, on a port of
// 127.0.0.1 that the operating system chooses, with args after the settings
// of cf. configInMemory runs the server with --in-memory. configSingleNode
// runs it with --data-dir and a new directory of the test. Inside
// startReadOnlyIn with no extra args, startIn returns the shared read-only
// server for cf. See awaitServer.
func startIn(t *testing.T, cf configuration, args ...string) *osmiaServer {
	t.Helper()
	if len(args) == 0 {
		if ro, ok := readOnlyFixtures.nearest(t); ok {
			if ro.cf != cf {
				t.Fatalf("startIn(%q) inside startReadOnlyIn for configuration %q", cf, ro.cf)
			}
			recordServerConfig(t, cf)
			return ro.srv
		}
	}
	recordServerConfig(t, cf)
	switch cf {
	case configInMemory:
		return startInMemoryServer(t, args...)
	case configSingleNode:
		dir := t.TempDir()
		s := startDiskServer(t, append([]string{"--data-dir", dir}, args...), nil)
		s.dataDir, s.args = dir, args
		return s
	case configHighAvailability:
	}
	t.Fatalf("startIn has no server for the configuration %q", cf)
	return nil
}

// restart stops the server s with SIGTERM, and starts a new server on its
// data directory, with the same arguments. It fails the test when s did not
// start for configSingleNode, and when s does not stop with 0.
func (s *osmiaServer) restart(t *testing.T) *osmiaServer {
	t.Helper()
	if s.dataDir == "" {
		t.Fatal("the server keeps no data on the disk, so a restart does not keep its data")
	}
	stopDiskServer(t, s)
	next := startDiskServer(t, append([]string{"--data-dir", s.dataDir}, s.args...), nil)
	next.dataDir, next.args = s.dataDir, s.args
	return next
}

// awaitServer returns the server of the osmia process p when the server has
// written the line of server_started. When the test ends, it stops the server
// with SIGTERM, and fails the test when the server does not exit with 0.
func awaitServer(t *testing.T, p *process) *osmiaServer {
	t.Helper()
	s := &osmiaServer{p: p}
	t.Cleanup(func() {
		select {
		case <-s.p.exited:
			return
		default:
		}
		if code := s.stop(t); code != 0 {
			t.Errorf("osmia exited with %d after SIGTERM, want 0", code)
		}
	})
	s.addr = p.awaitStarted(t)
	return s
}

// awaitStarted waits until the process wrote the line of server_started, and
// returns the address of the line. The server answers no request before it
// wrote this line. So the line is the sign that the server is ready, and a
// test does not try to connect before it.
//
// The line has the level info. A server with a higher log level does not
// write it.
func (p *process) awaitStarted(t *testing.T) string {
	t.Helper()
	started := eventLine("server_started")
	lines := p.await(t, "the log line of server_started", func(lines []outputLine) bool {
		return slices.ContainsFunc(lines, started)
	})
	line := lines[slices.IndexFunc(lines, started)]
	addr, _ := line.fields["address"].(string)
	if addr == "" {
		t.Fatalf("the line of server_started has no address: %s", line.text)
	}
	return addr
}

// listensOn reports whether addr is the address of a server whose setting
// --listen is listen. With the port 0 in listen, addr has the host of listen
// and the port that the operating system chose.
func listensOn(addr, listen string) bool {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return false
	}
	if port != "0" {
		return addr == listen
	}
	gotHost, gotPort, err := net.SplitHostPort(addr)
	return err == nil && gotHost == host && gotPort != "0"
}

// takenAddress listens on a port of 127.0.0.1 that the operating system
// chooses, until the test ends, and returns the address. A server with this
// address in --listen does not start, because the port is in use.
func takenAddress(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", listenAnyPort)
	if err != nil {
		t.Fatalf("listen on a port: %v", err)
	}
	t.Cleanup(func() {
		if err := ln.Close(); err != nil {
			t.Errorf("close the listener on %s: %v", ln.Addr(), err)
		}
	})
	return ln.Addr().String()
}

// connects reports whether the address addr accepts a connection now. No
// listener refuses the connection. A listener that closes at this moment
// resets the connection, and that is no connection too. connects fails the
// test for any other error.
func connects(t *testing.T, addr string) bool {
	t.Helper()
	var d net.Dialer
	conn, err := d.DialContext(t.Context(), "tcp", addr)
	if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) {
		return false
	}
	if err != nil {
		t.Fatalf("connect to %s: %v", addr, err)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("close the connection to %s: %v", addr, err)
	}
	return true
}

// baseURL returns the URL of the server.
func (s *osmiaServer) baseURL() string { return "http://" + s.addr }

// stop sends SIGTERM to the server, and returns its exit code. A server
// that does not exit within processLimit gets SIGQUIT, so that its stderr
// shows its stacks, and the test fails.
func (s *osmiaServer) stop(t *testing.T) int {
	t.Helper()
	exit, err := s.p.proc.Stop(processLimit)
	if err != nil {
		t.Fatalf("stop osmia: %v", err)
	}
	return exit.Code()
}

func TestServerAnswersAndStopsOnSIGTERM(t *testing.T) {
	parallel(t)
	runScenario(t, scenario{
		entry:  AllEntryPoints(),
		config: AllConfigs(),
		send:   NoTransactions("calls GetServerInfo only"),
		run: func(t *testing.T, c combination) {
			s := startIn(t, c.configuration)
			got := newClient(t, s, c.entryPoint).getServerInfo(t)
			if got.code != connect.CodeUnimplemented && got.code != 0 {
				t.Errorf("GetServerInfo = %+v, want a response or UNIMPLEMENTED", got)
			}
			if code := s.stop(t); code != 0 {
				t.Errorf("osmia exited with %d after SIGTERM, want 0", code)
			}
			// The request above got its answer on the address of the line of
			// server_started. --listen has the port 0, so the line has the
			// port that the operating system chose.
			if !listensOn(s.addr, listenAnyPort) {
				t.Errorf("the line of server_started has the address %s, want the host of --listen %s and the port that the operating system chose", s.addr, listenAnyPort)
			}
			lines := s.p.logLines()
			if len(lines) == 0 || lines[len(lines)-1].fields["event"] != "server_stopped" {
				t.Errorf("the last log line is not server_stopped: %q", lines)
			}
		},
	})
}
