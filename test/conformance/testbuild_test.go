package conformance

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The tests in this file check that the ports for tests are in the test-only
// build, and not in the release build.

// testportPackage is the import path of the package that holds the ports.
const testportPackage = "github.com/osmiadb/osmia/internal/testkit/testport"

// controlEnv names the environment variable that gives the test-only build
// the path of the control socket.
const controlEnv = "OSMIA_TEST_CONTROL"

func TestRunnerOnlyTheTestOnlyBuildHasThePorts(t *testing.T) {
	parallel(t)
	if got := testportSymbols(t, osmiaPath(t)); len(got) != 0 {
		t.Errorf("the release binary has %d symbols of %s, want none: %q", len(got), testportPackage, got)
	}
	got := testportSymbols(t, osmiaTestPath(t))
	for _, port := range []string{"faults", "scenes", "defects"} {
		if !slices.Contains(got, testportPackage+"."+port) {
			t.Errorf("the test-only binary has no symbol %s.%s", testportPackage, port)
		}
	}
}

// testportSymbols returns the names of the symbols of the binary at path that
// belong to the package of the ports.
func testportSymbols(t *testing.T, path string) []string {
	t.Helper()
	out, err := exec.Command("go", "tool", "nm", path).Output()
	if err != nil {
		t.Fatalf("list the symbols of %s: %v", path, err)
	}
	var names []string
	for line := range strings.Lines(string(out)) {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if name := fields[len(fields)-1]; strings.HasPrefix(name, testportPackage+".") {
			names = append(names, name)
		}
	}
	return names
}

func TestRunnerReleaseBuildIgnoresTheControlSocket(t *testing.T) {
	parallel(t)
	ln, path := listenControl(t)
	p := startOsmia(t, []string{badFlag}, []string{controlEnv + "=" + path})
	if code := p.wait(t); code != 3 {
		t.Errorf("osmia exited with %d, want 3", code)
	}
	// The process has exited, so a connection that it made waits in the
	// queue of the listener.
	if !firstToConnect(t, ln, path) {
		t.Error("the release binary connected to the control socket")
	}
}

// firstToConnect connects to the control socket at path, and reports whether
// that connection is the first one that ln has. The listener gives its
// connections in the order in which they came. So firstToConnect reports
// false when another connection waits in the queue of the listener. It reads
// the first connection to its end, so the client of an earlier connection
// must have closed it.
func firstToConnect(t *testing.T, ln *net.UnixListener, path string) bool {
	t.Helper()
	const mark = "the connection of the test"
	own, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatalf("connect to the control socket: %v", err)
	}
	defer func() {
		if err := own.Close(); err != nil {
			t.Errorf("close the connection of the test to the control socket: %v", err)
		}
	}()
	if _, err := own.Write([]byte(mark)); err != nil {
		t.Fatalf("write to the control socket: %v", err)
	}
	// The end of the writes ends the read of the mark below.
	if err := own.CloseWrite(); err != nil {
		t.Fatalf("end the writes to the control socket: %v", err)
	}
	first, err := ln.Accept()
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	defer func() {
		if err := first.Close(); err != nil {
			t.Errorf("close the first connection of the control socket: %v", err)
		}
	}()
	got, err := io.ReadAll(first)
	if err != nil {
		t.Fatalf("read the first connection of the control socket: %v", err)
	}
	return string(got) == mark
}

// TestRunnerSeesAConnectionThatCameBeforeItsOwn checks firstToConnect with a
// connection of a client that connected and went away, as a process does that
// connects and exits.
func TestRunnerSeesAConnectionThatCameBeforeItsOwn(t *testing.T) {
	parallel(t)
	ln, path := listenControl(t)
	if !firstToConnect(t, ln, path) {
		t.Error("firstToConnect reports another connection on a listener that has none")
	}
	earlier, err := net.DialUnix("unix", nil, &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatalf("connect to the control socket: %v", err)
	}
	if err := earlier.Close(); err != nil {
		t.Fatalf("close the earlier connection: %v", err)
	}
	if firstToConnect(t, ln, path) {
		t.Error("firstToConnect reports no other connection, and one came before the connection of the test")
	}
}

func TestRunnerTestOnlyBuildServesThePorts(t *testing.T) {
	parallel(t)
	ln, path := listenControl(t)
	p := startOsmiaTest(t, []string{badFlag}, []string{controlEnv + "=" + path})
	conn := acceptFrom(t, ln, p)
	r := bufio.NewScanner(conn)
	request := func(req string) map[string]any {
		t.Helper()
		if _, err := conn.Write([]byte(req + "\n")); err != nil {
			t.Fatalf("send %s: %v", req, err)
		}
		if !r.Scan() {
			t.Fatalf("no response to %s: %v", req, r.Err())
		}
		var resp map[string]any
		if err := json.Unmarshal(r.Bytes(), &resp); err != nil {
			t.Fatalf("decode the response to %s: %v", req, err)
		}
		return resp
	}
	send := func(req string) map[string]any {
		t.Helper()
		resp := request(req)
		if resp["error"] != nil {
			t.Errorf("%s failed: %v", req, resp["error"])
		}
		return resp
	}

	resp := send(`{"op":"ports"}`)
	if got, want := resp["ports"], []any{"fault", "scene", "defect", "threshold"}; !jsonEqual(got, want) {
		t.Errorf("ports = %v, want %v", got, want)
	}
	if got, want := resp["fault_kinds"], []any{"disk", "clock", "network"}; !jsonEqual(got, want) {
		t.Errorf("fault kinds = %v, want %v", got, want)
	}
	send(`{"op":"fault","kind":"clock","name":"stop_wait","on":false}`)
	send(`{"op":"defect","name":"serve_twice","on":false}`)
	send(`{"op":"threshold","on":true}`)
	if got := send(`{"op":"scene","name":"checkpoint_written"}`)["count"]; got != 0.0 {
		t.Errorf("scene count = %v, want 0", got)
	}
	// A name that is not in the list of names gets a structured unknown_name
	// error with port, name, and (for faults) kind metadata, so a test that
	// spells a name wrong does not pass with no fault, defect, or scene.
	for _, tc := range []struct {
		req  string
		meta map[string]string
	}{
		{`{"op":"fault","kind":"clock","name":"stop_wiat","on":true}`, map[string]string{"port": "fault", "kind": "clock", "name": "stop_wiat"}},
		{`{"op":"fault","kind":"disk","name":"stop_wait","on":true}`, map[string]string{"port": "fault", "kind": "disk", "name": "stop_wait"}},
		{`{"op":"defect","name":"serve_twcie","on":true}`, map[string]string{"port": "defect", "name": "serve_twcie"}},
		{`{"op":"scene","name":"serve_twice"}`, map[string]string{"port": "scene", "name": "serve_twice"}},
	} {
		resp := request(tc.req)
		if got, _ := resp["reason"].(string); got != "unknown_name" {
			t.Errorf("%s got reason %q (resp %v), want %q", tc.req, got, resp, "unknown_name")
		}
		gotMeta, _ := resp["metadata"].(map[string]any)
		if len(gotMeta) != len(tc.meta) {
			t.Errorf("%s got metadata %v, want %v", tc.req, gotMeta, tc.meta)
			continue
		}
		for k, want := range tc.meta {
			if got, _ := gotMeta[k].(string); got != want {
				t.Errorf("%s metadata[%q] = %v, want %q", tc.req, k, gotMeta[k], want)
			}
		}
	}
	select {
	case <-p.exited:
		t.Fatal("the test-only binary exited before the resume request")
	default:
	}
	send(`{"op":"resume"}`)
	if code := p.wait(t); code != 3 {
		t.Errorf("osmia exited with %d after the resume request, want 3", code)
	}
	if err := conn.Close(); err != nil {
		t.Error(err)
	}
}

func TestRunnerTestOnlyBuildFailsWithoutTheControlSocket(t *testing.T) {
	parallel(t)
	p := startOsmiaTest(t, nil, []string{controlEnv + "=" + filepath.Join(t.TempDir(), "missing.sock")})
	if code := p.wait(t); code != 3 {
		t.Errorf("osmia exited with %d, want 3", code)
	}
	lines := p.stderrLines()
	if len(lines) != 1 || !strings.Contains(lines[0].text, "connect to the test control socket") {
		t.Errorf("osmia wrote %q to stderr, want 1 line about the control socket", lines)
	}
}

// listenControl listens on a new Unix domain socket, and returns the listener
// and the path of the socket. The listener closes when the test ends.
func listenControl(t *testing.T) (*net.UnixListener, string) {
	t.Helper()
	// A socket path has a short limit, so the directory is not t.TempDir.
	dir, err := os.MkdirTemp("", "osmia-control-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	path := filepath.Join(dir, "control.sock")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			t.Error(err)
		}
	})
	return ln, path
}

// acceptFrom returns the connection that the process p makes to ln. It fails
// the test when p exits and ln has no connection for the test.
func acceptFrom(t *testing.T, ln *net.UnixListener, p *process) net.Conn {
	t.Helper()
	// The exit of the process closes the listener, and that ends the Accept
	// below. So the test waits in Accept only, and it looks at the exit after
	// Accept returned.
	closed := make(chan error, 1)
	stop := context.AfterFunc(p.life, func() { closed <- ln.Close() })
	conn, err := ln.Accept()
	if !stop() {
		// The process has exited, and its exit closes the listener.
		if cerr := <-closed; cerr != nil {
			t.Errorf("close the listener of the control socket: %v", cerr)
		}
	}
	if err != nil && p.life.Err() != nil {
		t.Fatalf("the process exited with %d before it connected to the control socket", p.wait(t))
	}
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	return conn
}

// TestRunnerAcceptFromFailsTheTestWhenTheProcessExits runs acceptFrom in a
// child of the test binary, with a process that exits and makes no
// connection. acceptFrom then fails the test of the child, and does not wait
// for a connection.
func TestRunnerAcceptFromFailsTheTestWhenTheProcessExits(t *testing.T) {
	parallel(t)
	const want = "before it connected to the control socket"
	if runsAsChild(t) {
		ln, _ := listenControl(t)
		exe, err := os.Executable()
		if err != nil {
			t.Fatalf("find the test binary: %v", err)
		}
		// A test binary that runs no test exits at once, and it connects to
		// no socket.
		p := startProgram(t, exe, []string{"-test.run=^$"}, []string{childEnv + "=" + t.Name()})
		conn := acceptFrom(t, ln, p)
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
		t.Fatal("acceptFrom returned a connection of a process that makes none")
	}

	path, argv, env := childCommand(t)
	p := startProgram(t, path, argv, env)
	if code := p.wait(t); code != 1 {
		t.Errorf("the child exited with %d, want 1 for a test that failed", code)
	}
	lines := p.stdoutLines()
	if !slices.ContainsFunc(lines, func(l outputLine) bool { return strings.Contains(l.text, want) }) {
		t.Errorf("the child did not report that the process exited %s: %q", want, lines)
	}
}

// jsonEqual reports whether a decoded JSON value equals want.
func jsonEqual(got any, want []any) bool {
	g, ok := got.([]any)
	return ok && slices.Equal(g, want)
}
