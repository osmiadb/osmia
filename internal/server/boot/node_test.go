package boot

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/node"
	"github.com/osmiadb/osmia/internal/process/config"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/server"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// testHalter returns a Halter whose exit function records the codes instead
// of ending the process, the buffer of its lines, and the codes.
func testHalter() (*halt.Halter, *bytes.Buffer, *[]int) {
	var buf bytes.Buffer
	var codes []int
	return halt.New(logging.New(&buf, slog.LevelInfo), func(code int) { codes = append(codes, code) }), &buf, &codes
}

// nodeDeps returns the Deps of a server on the data directory dir, with the
// Halter h.
func nodeDeps(dir string, h *halt.Halter) server.Deps {
	return server.Deps{Config: config.Config{DataDir: dir}, Clock: clock.Real{}, Halt: h}
}

// A data directory that cannot be opened for another reason than a failed
// write or corrupted data fails the start, and does not stop the process.
func TestOpenNodeFailureIsAStartupError(t *testing.T) {
	h, _, codes := testHalter()
	ex := backgroundtest.New(t, clock.Real{})
	dir := filepath.Join(t.TempDir(), "data")
	first, err := openNode(t.Context(), nodeDeps(dir, h), vfs.OS{}, nil, ex, nil)
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	t.Cleanup(func() {
		if err := first.Close(t.Context(), true); err != nil {
			t.Errorf("close the node: %v", err)
		}
	})
	// The WAL of the first node holds the lock of the directory.
	_, err = openNode(t.Context(), nodeDeps(dir, h), vfs.OS{}, nil, ex, nil)
	if _, ok := errors.AsType[*server.StartupError](err); !ok {
		t.Errorf("open a locked data directory = %v, want a *StartupError", err)
	}
	if got := *codes; len(got) != 0 {
		t.Errorf("the exit codes are %v, want none", got)
	}
}

// A WAL that holds corrupted data stops the process when the server opens
// the node.
func TestOpenNodeStopsTheProcessOnACorruptedWAL(t *testing.T) {
	h, buf, codes := testHalter()
	ex := backgroundtest.New(t, clock.Real{})
	dir := filepath.Join(t.TempDir(), "data")
	n, err := openNode(t.Context(), nodeDeps(dir, h), vfs.OS{}, nil, ex, nil)
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	if err := n.Close(t.Context(), true); err != nil {
		t.Fatalf("close the node: %v", err)
	}
	segments, err := filepath.Glob(filepath.Join(dir, node.WALDir, "*.wal"))
	if err != nil || len(segments) == 0 {
		t.Fatalf("find the WAL segments: %v %v", segments, err)
	}
	if err := os.WriteFile(segments[0], bytes.Repeat([]byte{0xab}, 64), 0o600); err != nil {
		t.Fatalf("corrupt the WAL segment: %v", err)
	}
	_, err = openNode(t.Context(), nodeDeps(dir, h), vfs.OS{}, nil, ex, nil)
	if e, ok := errors.AsType[*halt.Error](err); !ok || e.Event != "data_corrupted" {
		t.Errorf("open a corrupted WAL = %v, want the *halt.Error of data_corrupted", err)
	}
	if got := *codes; len(got) != 1 || got[0] != 1 {
		t.Errorf("the exit codes are %v, want [1]", got)
	}
	if !strings.Contains(buf.String(), `"event":"data_corrupted"`) {
		t.Errorf("the stop wrote %q, want a line of data_corrupted", buf.String())
	}
}
