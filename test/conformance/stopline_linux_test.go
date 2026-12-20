//go:build linux

package conformance

import (
	"bufio"
	"errors"
	"io"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

// fullPipe returns a pipe whose buffer is full, so that a write to w blocks
// until something reads r, and the size of the buffer. The pipe closes when
// the test ends.
func fullPipe(t *testing.T) (r, w *os.File, size int) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, f := range []*os.File{r, w} {
			if err := f.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
				t.Error(err)
			}
		}
	})
	size, err = unix.FcntlInt(w.Fd(), unix.F_GETPIPE_SZ, 0)
	if err != nil {
		t.Fatalf("get the size of the pipe: %v", err)
	}
	// An empty pipe takes a write of its whole size without a wait.
	if _, err := w.Write(make([]byte, size)); err != nil {
		t.Fatalf("fill the pipe: %v", err)
	}
	return r, w, size
}

// When the line of a stop does not return within its limit, the server stops
// without the line, with the exit code 4. Its stdout is a pipe that nothing
// reads, so the write of the line blocks. The clock fault makes the limit
// pass at once.
func TestStopExitsWith4WhenTheLineOfTheStopBlocks(t *testing.T) {
	parallel(t)
	dir := t.TempDir()
	seedDiskWAL(t, dir, 30)
	flipCommittedByte(t, dir)
	r, w, size := fullPipe(t)

	ln, path := listenControl(t)
	admission.AdmitWeight(t, serverWeight(false))
	p := startProgramTo(t, osmiaTestPath(t), []string{"--listen", listenAnyPort, "--data-dir", dir}, osmiaEnv([]string{controlEnv + "=" + path}), w)
	conn := acceptFrom(t, ln, p)
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	c := bufio.NewScanner(conn)
	for _, req := range []string{`{"op":"fault","kind":"clock","name":"stop_line","on":true}`, `{"op":"resume"}`} {
		if _, err := conn.Write([]byte(req + "\n")); err != nil {
			t.Fatalf("send %s: %v", req, err)
		}
		if !c.Scan() {
			t.Fatalf("no response to %s: %v", req, c.Err())
		}
		if c.Text() != "{}" {
			t.Fatalf("the response to %s is %s, want {}", req, c.Text())
		}
	}

	if code := p.wait(t); code != 4 {
		t.Fatalf("osmia exited with %d, want 4: stderr %q", code, p.stderrLines())
	}
	// The process has exited. After the test closes its own end, the pipe
	// holds only what the test wrote.
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	n, err := io.Copy(io.Discard, r)
	if err != nil {
		t.Fatal(err)
	}
	if n != int64(size) {
		t.Errorf("osmia wrote %d bytes to stdout, want none", n-int64(size))
	}
}
