package harness

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// A server process of the test-only build opens a control connection to the
// Unix socket that the environment names, and waits until the harness sends
// the resume request. Through the connection, the harness then moves the
// clock of the operating system, as the server reads it, and turns on the
// faults of the clock.

// socketDir makes a new directory for a Unix socket. The path of a socket
// has a short limit, so the directory is in the temporary directory of the
// operating system, and not under the directory of a run.
func socketDir() (string, error) {
	dir, err := os.MkdirTemp("", "osmia-harness-")
	if err != nil {
		return "", fmt.Errorf("make the directory of a Unix socket: %w", err)
	}
	return dir, nil
}

// controlSocket is a Unix socket that takes the control connection of one
// server process.
type controlSocket struct {
	dir, path string
	ln        *net.UnixListener
}

// listenControl listens on a new control socket.
func listenControl() (*controlSocket, error) {
	dir, err := socketDir()
	if err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "control.sock")
	ln, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		return nil, errors.Join(fmt.Errorf("listen on the control socket: %w", err), os.RemoveAll(dir))
	}
	return &controlSocket{dir: dir, path: path, ln: ln}, nil
}

// accept returns the connection that the server process makes. It fails
// when life ends first: the process exited before it connected.
func (s *controlSocket) accept(life context.Context) (net.Conn, error) {
	closed := make(chan error, 1)
	stop := context.AfterFunc(life, func() { closed <- s.ln.Close() })
	conn, err := s.ln.Accept()
	if !stop() {
		if cerr := <-closed; cerr != nil {
			err = errors.Join(err, fmt.Errorf("close the control socket: %w", cerr))
		}
		if conn == nil {
			return nil, fmt.Errorf("the server process exited before it connected to the control socket: %w", err)
		}
	}
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// close closes the socket and removes its directory.
func (s *controlSocket) close() error {
	err := s.ln.Close()
	if errors.Is(err, net.ErrClosed) {
		err = nil
	}
	return errors.Join(err, os.RemoveAll(s.dir))
}

// controlRequest is a request on a control connection.
type controlRequest struct {
	Op string `json:"op"`
	// Kind is the kind of the fault of the fault request, and On says
	// whether the request turns the fault on.
	Kind string `json:"kind,omitempty"`
	Name string `json:"name,omitempty"`
	On   bool   `json:"on,omitempty"`
	// Set is the time to which the clock request sets the clock, in RFC
	// 3339, and Advance is the positive duration by which it advances it.
	Set     string `json:"set,omitempty"`
	Advance string `json:"advance,omitempty"`
	// Count is the least number of the goroutines that the stalled request
	// waits for at the point of the fault.
	Count int `json:"count,omitempty"`
	// Names is the list of scene names requested by a scenes op.
	Names []string `json:"names,omitempty"`
	// Mode, AvailBytes, CapBytes, and ENOSPC configure a space request.
	Mode       string  `json:"mode,omitempty"`
	AvailBytes *uint64 `json:"avail_bytes,omitempty"`
	CapBytes   *uint64 `json:"cap_bytes,omitempty"`
	ENOSPC     bool    `json:"enospc,omitempty"`
}

// controlResponse is the response to a controlRequest.
type controlResponse struct {
	Error string `json:"error,omitempty"`
	// Now is the time of the clock after a clock or space request.
	Now string `json:"now,omitempty"`
	// Count is the count of a scene request.
	Count *uint64 `json:"count,omitempty"`
	// Scenes holds the counts returned by a scenes request.
	Scenes map[string]uint64 `json:"scenes,omitempty"`
	// AvailBytes, UsedBytes, and SpaceGen are returned by a space request.
	AvailBytes *uint64 `json:"avail_bytes,omitempty"`
	UsedBytes  *uint64 `json:"used_bytes,omitempty"`
	SpaceGen   *uint64 `json:"space_gen,omitempty"`
	// PinnedCloneBytes is returned by a clone_pinned request.
	PinnedCloneBytes *int64 `json:"pinned_clone_bytes,omitempty"`
}

// controlClockHook observes os_clock moves sent over a control connection.
type controlClockHook interface {
	begin(req controlRequest) opt.Val[int]
	finish(id int, res controlResponse, ok bool)
}

// control is the control connection of a server process.
type control struct {
	mu        sync.Mutex
	conn      net.Conn
	in        *bufio.Reader
	clockHook controlClockHook
}

func newControl(conn net.Conn) *control { return &control{conn: conn, in: bufio.NewReader(conn)} }

func (c *control) setClockHook(h controlClockHook) {
	c.mu.Lock()
	c.clockHook = h
	c.mu.Unlock()
}

// do sends req, and returns the response. It fails when the response has
// an error.
func (c *control) do(req controlRequest) (controlResponse, error) {
	b, err := json.Marshal(req)
	if err != nil {
		return controlResponse{}, fmt.Errorf("encode the %s request: %w", req.Op, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.doLocked(req, b)
}

// doWithTimeout sends req with a bounded socket deadline and clears the
// deadline before releasing c.mu.
func (c *control) doWithTimeout(req controlRequest, timeout time.Duration) (controlResponse, error) {
	b, err := json.Marshal(req)
	if err != nil {
		return controlResponse{}, fmt.Errorf("encode the %s request: %w", req.Op, err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.conn.SetDeadline(clock.Deadline(clock.Monotonic().Add(timeout))); err != nil {
		return controlResponse{}, fmt.Errorf("set deadline for the %s request: %w", req.Op, err)
	}
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()
	return c.doLocked(req, b)
}

func (c *control) doLocked(req controlRequest, b []byte) (controlResponse, error) {
	hook := c.clockHook
	var hookID opt.Val[int]
	if hook != nil && req.Op == "clock" && req.Name == testport.OsClock {
		hookID = hook.begin(req)
	}
	if _, err := c.conn.Write(append(b, '\n')); err != nil {
		if id, ok := hookID.Get(); ok {
			hook.finish(id, controlResponse{}, false)
		}
		return controlResponse{}, fmt.Errorf("send the %s request: %w", req.Op, err)
	}
	line, err := c.in.ReadBytes('\n')
	if err != nil {
		if id, ok := hookID.Get(); ok {
			hook.finish(id, controlResponse{}, false)
		}
		return controlResponse{}, fmt.Errorf("read the response to the %s request: %w", req.Op, err)
	}
	var res controlResponse
	if err := json.Unmarshal(line, &res); err != nil {
		if id, ok := hookID.Get(); ok {
			hook.finish(id, controlResponse{}, false)
		}
		return controlResponse{}, fmt.Errorf("decode the response to the %s request: %w", req.Op, err)
	}
	if res.Error != "" {
		if id, ok := hookID.Get(); ok {
			hook.finish(id, res, false)
		}
		return res, fmt.Errorf("the %s request failed: %s", req.Op, res.Error)
	}
	if id, ok := hookID.Get(); ok {
		hook.finish(id, res, true)
	}
	return res, nil
}

// close closes the connection.
func (c *control) close() error { return c.conn.Close() }
