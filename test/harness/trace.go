package harness

import (
	"bufio"
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/journal/commitlog"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// A child process traces the writes, the truncates, and the syncs of the WAL
// segments on its disk. The WAL keeps each segment in a file whose name ends
// in .wal. It writes a new segment under a name that also ends in .tmp, and
// renames it before it writes the first frame. It writes the header of a
// segment at offset 0, and each frame with one write after the header. The
// harness reads the trace after the process ends: to find where a kill
// landed, to find the cut of a torn tail, and to find the committed frames.
//
// The trace also counts the operations of the checkpoints: the creates, the
// writes, the syncs, and the renames of the manifests of the KV Store, whose
// switch makes the state durable (checkpointFile), and the removes of the WAL
// segments. A process
// that kills itself writes a line of the kill first, which names the file of
// the operation at whose start the kill lands.

// The operations of a traceLine.
const (
	traceWrite    = "write"
	traceSync     = "sync"
	traceTruncate = "truncate"
	// traceKill is a kill at the start of the sync of a frame, and
	// traceKillCheckpoint a kill at the start of an operation of a
	// checkpoint. File names the file of the operation.
	traceKill           = "kill"
	traceKillCheckpoint = "kill_in_checkpoint"
)

// manifestSuffix ends the name of each manifest of the KV Store, without
// .tmp.
const manifestSuffix = ".manifest"

// checkpointFile reports whether the file at path is a manifest of the KV
// Store, also under its name that ends in .tmp. A checkpoint is a flush of
// the KV Store, which switches the manifest. The other flushes and steps of
// the KV Store switch it too, so the kills land also there.
func checkpointFile(path string) bool {
	return strings.HasSuffix(strings.TrimSuffix(filepath.Base(path), ".tmp"), manifestSuffix)
}

// traceLine is one line of a trace: an operation on a WAL segment that
// returned without an error.
type traceLine struct {
	Op string `json:"op"`
	// File is the name of the segment, without .tmp.
	File string `json:"file"`
	// Off is the offset of a write, and the new size of a truncate.
	Off int64 `json:"off,omitzero"`
	// Len is the number of bytes of a write.
	Len int64 `json:"len,omitzero"`
	// First is the LSN of the first entry of the frame of a write, and
	// Entries the number of the entries of the frame, which the header of
	// the frame gives.
	First   uint64 `json:"first,omitzero"`
	Entries int    `json:"entries,omitzero"`
}

// frame reports whether l is the write of a frame.
func (l traceLine) frame() bool { return l.Op == traceWrite && l.Off > 0 }

// kill reports whether l is the line of a kill.
func (l traceLine) kill() bool { return l.Op == traceKill || l.Op == traceKillCheckpoint }

// segmentName returns the name of the WAL segment at path, without .tmp, and
// reports whether path is a WAL segment.
func segmentName(path string) (string, bool) {
	name := strings.TrimSuffix(filepath.Base(path), ".tmp")
	return name, strings.HasSuffix(name, ".wal")
}

// tracer writes the trace of a disk. Its methods are safe for concurrent
// use.
type tracer struct {
	mu  sync.Mutex
	out io.Writer
	// err is the first error of a write to out.
	err error
	// frames is the number of frames that the trace has.
	frames int
	// syncs is the number of syncs of a segment after a frame.
	syncs int
	// pending says that a frame has no sync after it.
	pending bool
	// killAt, when it is not 0, is the number of the sync of a frame at
	// whose start kill runs.
	killAt int
	// checkpointOps is the number of the operations of the checkpoints so
	// far, and killAtCheckpoint, when it is not 0, is the number of the
	// operation at whose start kill runs.
	checkpointOps    int
	killAtCheckpoint int
	kill             func()
}

// line writes l to the trace, with one write.
func (t *tracer) line(l traceLine) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.write(l)
}

// write writes l to the trace. It runs with mu held.
func (t *tracer) write(l traceLine) {
	switch {
	case l.frame():
		t.frames++
		t.pending = true
	case l.Op == traceSync:
		t.pending = false
	}
	if t.err != nil {
		return
	}
	b, err := json.Marshal(l)
	if err == nil {
		_, err = t.out.Write(append(b, '\n'))
	}
	if err != nil {
		t.err = fmt.Errorf("write the trace of the disk: %w", err)
	}
}

// beforeSync runs before a sync of the WAL segment name. It kills the
// process at the start of the sync of the frame number killAt.
func (t *tracer) beforeSync(name string) {
	t.mu.Lock()
	if !t.pending {
		t.mu.Unlock()
		return
	}
	t.syncs++
	if t.killAt != 0 && t.syncs == t.killAt {
		t.killAfter(traceLine{Op: traceKill, File: name})
	}
	t.mu.Unlock()
}

// beforeCheckpointOp runs before an operation of a checkpoint on the file at
// path. It kills the process at the start of the operation number
// killAtCheckpoint.
func (t *tracer) beforeCheckpointOp(path string) {
	t.mu.Lock()
	t.checkpointOps++
	if t.killAtCheckpoint != 0 && t.checkpointOps == t.killAtCheckpoint {
		t.killAfter(traceLine{Op: traceKillCheckpoint, File: strings.TrimSuffix(filepath.Base(path), ".tmp")})
	}
	t.mu.Unlock()
}

// killAfter writes the line l of a kill, and runs kill, which ends the
// process. It runs with mu held, and holds mu while kill runs, so that no
// other goroutine of the process writes a line after the line of the kill.
func (t *tracer) killAfter(l traceLine) {
	t.write(l)
	t.kill()
}

// failed returns the first error of a write to the trace, or nil.
func (t *tracer) failed() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.err
}

// newTraceDisk returns a disk that passes each operation to fsys, and traces
// to t the operations on the WAL segments.
func newTraceDisk(fsys vfs.FS, t *tracer) vfs.FS {
	wrap := func(name string, f vfs.File, err error) (vfs.File, error) {
		if err != nil {
			return nil, err
		}
		if checkpointFile(name) {
			return checkpointFileOps(f, t, name), nil
		}
		seg, ok := segmentName(name)
		if !ok {
			return f, nil
		}
		return traceFile(f, t, seg), nil
	}
	return &vfstest.HookFS{
		Base: fsys,
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			if checkpointFile(name) {
				t.beforeCheckpointOp(name)
			}
			f, err := base.Create(name)
			return wrap(name, f, err)
		},
		OnRename: func(base vfs.FS, oldname, newname string) error {
			if checkpointFile(oldname) {
				t.beforeCheckpointOp(oldname)
			}
			return base.Rename(oldname, newname)
		},
		// Only a checkpoint, or a start after a checkpoint that a crash
		// stopped, removes a WAL segment.
		OnRemove: func(base vfs.FS, name string) error {
			if strings.HasSuffix(name, walSuffix) {
				t.beforeCheckpointOp(name)
			}
			return base.Remove(name)
		},
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Open(name)
			return wrap(name, f, err)
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.OpenReadWrite(name)
			return wrap(name, f, err)
		},
	}
}

// traceFile returns f, an open WAL segment of the disk of newTraceDisk, whose
// writes at an offset, truncates, and syncs it traces to t under the name
// seg. Its Write fails, because the WAL writes a segment only at an offset.
func traceFile(f vfs.File, t *tracer, seg string) vfs.File {
	return &vfstest.HookFile{
		Base: f,
		OnWriteAt: func(base vfs.File, p []byte, off int64) (int, error) {
			n, err := base.WriteAt(p, off)
			if err == nil {
				l := traceLine{Op: traceWrite, File: seg, Off: off, Len: int64(n)}
				if l.frame() {
					// A write after the header of the segment is one whole frame.
					if first, count, herr := commitlog.FrameFirstLSN(p); herr == nil {
						l.First, l.Entries = uint64(first), count
					}
				}
				t.line(l)
			}
			return n, err
		},
		OnWrite: func(vfs.File, []byte) (int, error) {
			return 0, &fs.PathError{Op: "write", Path: seg, Err: errors.New("the trace of the disk takes only writes at an offset to a WAL segment")}
		},
		OnTruncate: func(base vfs.File, size int64) error {
			err := base.Truncate(size)
			if err == nil {
				t.line(traceLine{Op: traceTruncate, File: seg, Off: size})
			}
			return err
		},
		OnSync: func(base vfs.File) error {
			t.beforeSync(seg)
			err := base.Sync()
			if err == nil {
				t.line(traceLine{Op: traceSync, File: seg})
			}
			return err
		},
	}
}

// checkpointFileOps returns f, an open file of checkpointFiles at path on the
// disk of newTraceDisk. Its writes and its syncs are operations of a
// checkpoint.
func checkpointFileOps(f vfs.File, t *tracer, path string) vfs.File {
	return &vfstest.HookFile{
		Base: f,
		OnWriteAt: func(base vfs.File, p []byte, off int64) (int, error) {
			t.beforeCheckpointOp(path)
			return base.WriteAt(p, off)
		},
		OnWrite: func(base vfs.File, p []byte) (int, error) {
			t.beforeCheckpointOp(path)
			return base.Write(p)
		},
		OnSync: func(base vfs.File) error {
			t.beforeCheckpointOp(path)
			return base.Sync()
		},
	}
}

// readTrace reads the trace in the file at path. A kill can end the trace in
// the middle of a line, so a last line without its end is not part of the
// trace.
func readTrace(path string) ([]traceLine, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the trace of the disk: %w", err)
	}
	data = data[:bytes.LastIndexByte(data, '\n')+1]
	var lines []traceLine
	s := bufio.NewScanner(bytes.NewReader(data))
	for n := 1; s.Scan(); n++ {
		var l traceLine
		if err := json.Unmarshal(s.Bytes(), &l, json.RejectUnknownMembers(true)); err != nil {
			return nil, fmt.Errorf("line %d of the trace of the disk %s is not a line of a trace: %w", n, path, err)
		}
		lines = append(lines, l)
	}
	if err := s.Err(); err != nil {
		return nil, fmt.Errorf("read the trace of the disk: %w", err)
	}
	return lines, nil
}

// killedInGroupCommit reports whether a trace that a kill ended ends in the
// write of a frame with no sync after it: the kill landed after the write
// of the frame, and before its sync returned. A line of the kill at the end
// is not an operation of the disk.
func killedInGroupCommit(trace []traceLine) bool {
	if len(trace) > 0 && trace[len(trace)-1].kill() {
		trace = trace[:len(trace)-1]
	}
	return len(trace) > 0 && trace[len(trace)-1].frame()
}

// killedInCommit reports whether a trace that a kill ended ends in the write
// of a frame of entries of transactions, with no sync after it. The entry at
// LSN 1 of a server starts the catalog, and the server commits it before it
// serves, so each entry after it is the entry of a transaction.
func killedInCommit(trace []traceLine) bool {
	if !killedInGroupCommit(trace) {
		return false
	}
	if trace[len(trace)-1].kill() {
		trace = trace[:len(trace)-1]
	}
	return trace[len(trace)-1].First > 1
}

// sharedSyncs returns the number of the syncs of a WAL segment in the trace
// that made a frame with two or more entries durable.
func sharedSyncs(trace []traceLine) int {
	n, pending := 0, 0
	for _, l := range trace {
		switch {
		case l.frame():
			pending = l.Entries
		case l.Op == traceSync:
			if pending >= 2 {
				n++
			}
			pending = 0
		}
	}
	return n
}

// killedInCheckpoint reports whether a trace ends with the line of a kill at
// an operation of a checkpoint.
func killedInCheckpoint(trace []traceLine) bool {
	return len(trace) > 0 && trace[len(trace)-1].Op == traceKillCheckpoint
}

// cutTornTail reports whether the trace has a truncate of a WAL segment.
// The WAL truncates a segment only to cut its torn tail.
func cutTornTail(trace []traceLine) bool {
	for _, l := range trace {
		if l.Op == traceTruncate {
			return true
		}
	}
	return false
}

// frameWrite is the place of one frame in a WAL segment.
type frameWrite struct {
	File string
	Off  int64
	Len  int64
}

// frameWrites returns the frames that the trace wrote, in order.
func frameWrites(trace []traceLine) []frameWrite {
	var out []frameWrite
	for _, l := range trace {
		if l.frame() {
			out = append(out, frameWrite{File: l.File, Off: l.Off, Len: l.Len})
		}
	}
	return out
}
