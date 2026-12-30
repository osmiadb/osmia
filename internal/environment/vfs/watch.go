package vfs

import (
	"errors"
	"io"
	"io/fs"
	"sync"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
)

// StallLimit is the longest time that a write or a sync on a Watch may take.
// A disk that stalls does not fail the call, so without a limit a commit
// waits for it without an end.
const StallLimit = 60 * time.Second

// ErrStalled is in the chain of the error of a write or a sync that did not
// return within StallLimit.
var ErrStalled = errors.New("the call did not return")

// StallError is the error of a write or a sync that did not return within
// the limit of its Watch. It has the operation, the path of the file, and
// the limit, and ErrStalled is in its chain.
type StallError struct {
	Op, Path string
	Limit    time.Duration
}

func (e *StallError) Error() string {
	return e.Op + " " + e.Path + ": " + ErrStalled.Error() + " within " + e.Limit.String()
}

func (e *StallError) Unwrap() error { return ErrStalled }

// Watch is an FS that measures each write and each sync of another FS:
// File.Write, File.WriteAt, File.Sync, and Dir.Sync. When one of them does
// not return within its limit, Watch calls its function stalled with a
// *StallError. The call itself goes on, and Watch returns its
// result when it returns. Watch passes the other operations to the other FS.
//
// One goroutine of the Watch, the watchdog, runs while a call is in flight.
// It sleeps until the earliest time at which a call in flight passes the
// limit, and then reports each call that passed it. A call itself starts no
// timer, so a write or a sync that returns in time costs only the record of
// its start. Close ends the watchdog.
type Watch struct {
	fs      FS
	limit   time.Duration
	now     func() clock.Mono
	stalled func(err error)

	mu sync.Mutex
	// calls holds the calls in flight, by the number that begin gave them.
	calls map[uint64]flight
	// next is the number of the next call.
	next uint64
	// watching is true while the watchdog runs.
	watching bool
	// closed is true after Close. Then no watchdog starts.
	closed bool

	// done is closed by Close, and ends the sleep of the watchdog.
	done chan struct{}
	// watchdogs counts the watchdog that runs.
	watchdogs sync.WaitGroup
}

// flight is a write or a sync in flight.
type flight struct {
	op, path string
	// deadline is the monotonic reading at which the call passes its limit.
	deadline clock.Mono
	// reported is true when the watchdog has reported the call.
	reported bool
}

// NewWatch returns a Watch that passes the operations to fsys, and calls
// stalled from its own goroutine for each write or sync that does not return
// within limit. The server passes StallLimit. now reads the time that
// passes, as the timers of the operating system on which the watchdog
// sleeps measure it.
func NewWatch(fsys FS, limit time.Duration, now func() clock.Mono, stalled func(err error)) *Watch {
	return &Watch{fs: fsys, limit: limit, now: now, stalled: stalled, calls: map[uint64]flight{}, done: make(chan struct{})}
}

// Close ends the watchdog, and waits until it has returned. After Close, the
// Watch reports no call. The Watch must not be closed twice.
func (w *Watch) Close() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	close(w.done)
	w.watchdogs.Wait()
}

// begin records the start of the operation op on the path, and returns the
// number of the call. The caller passes the number to end when the call
// returns.
func (w *Watch) begin(op, path string) uint64 {
	w.mu.Lock()
	id := w.next
	w.next++
	w.calls[id] = flight{op: op, path: path, deadline: w.now().Add(w.limit)}
	start := !w.watching && !w.closed
	if start {
		w.watching = true
		w.watchdogs.Add(1)
	}
	w.mu.Unlock()
	if start {
		go w.watchdog()
	}
	return id
}

// end records that the call id returned.
func (w *Watch) end(id uint64) {
	w.mu.Lock()
	delete(w.calls, id)
	w.mu.Unlock()
}

// watchdog reports the calls that pass their limit. It returns when no call
// in flight is left to report. Each call has the same limit, so a call that
// begins while the watchdog sleeps passes its limit after the deadline for
// which the watchdog sleeps.
func (w *Watch) watchdog() {
	defer w.watchdogs.Done()
	for {
		w.mu.Lock()
		deadline, ok := w.earliest()
		if !ok || w.closed {
			w.watching = false
			w.mu.Unlock()
			return
		}
		w.mu.Unlock()
		if !w.sleepUntil(deadline) {
			continue
		}

		w.mu.Lock()
		now := w.now()
		var errs []error
		for id, f := range w.calls {
			if !f.reported && !now.Before(f.deadline) {
				f.reported = true
				w.calls[id] = f
				errs = append(errs, &StallError{Op: f.op, Path: f.path, Limit: w.limit})
			}
		}
		w.mu.Unlock()
		for _, err := range errs {
			w.stalled(err)
		}
	}
}

// earliest returns the earliest deadline of the calls in flight that are not
// reported. It reports false when there is no such call. w.mu must be held.
func (w *Watch) earliest() (clock.Mono, bool) {
	var deadline clock.Mono
	found := false
	for _, f := range w.calls {
		if !f.reported && (!found || f.deadline.Before(deadline)) {
			deadline, found = f.deadline, true
		}
	}
	return deadline, found
}

// sleepUntil returns true at the monotonic reading t, or false when Close ends
// the sleep before t.
func (w *Watch) sleepUntil(t clock.Mono) bool {
	d := t.Sub(w.now())
	if d <= 0 {
		return true
	}
	tm := clock.NewElapsedTimer(d)
	defer tm.Stop()
	select {
	case <-tm.C():
		return true
	case <-w.done:
		return false
	}
}

func (w *Watch) Create(name string) (File, error) {
	f, err := w.fs.Create(name)
	if err != nil {
		return nil, err
	}
	return &watchFile{w: w, file: f, path: name}, nil
}

func (w *Watch) Open(name string) (File, error) {
	f, err := w.fs.Open(name)
	if err != nil {
		return nil, err
	}
	return &watchFile{w: w, file: f, path: name}, nil
}

func (w *Watch) OpenReadWrite(name string) (File, error) {
	f, err := w.fs.OpenReadWrite(name)
	if err != nil {
		return nil, err
	}
	return &watchFile{w: w, file: f, path: name}, nil
}

func (w *Watch) OpenDir(name string) (Dir, error) {
	d, err := w.fs.OpenDir(name)
	if err != nil {
		return nil, err
	}
	return &watchDir{w: w, dir: d, path: name}, nil
}

func (w *Watch) Mkdir(name string) error { return w.fs.Mkdir(name) }

func (w *Watch) Remove(name string) error { return w.fs.Remove(name) }

func (w *Watch) Rename(oldname, newname string) error { return w.fs.Rename(oldname, newname) }

func (w *Watch) Link(oldname, newname string) error { return w.fs.Link(oldname, newname) }

func (w *Watch) List(name string) ([]string, error) { return w.fs.List(name) }

func (w *Watch) Stat(name string) (fs.FileInfo, error) { return w.fs.Stat(name) }

func (w *Watch) Lock(name string) (io.Closer, error)    { return w.fs.Lock(name) }
func (w *Watch) LockDir(name string) (io.Closer, error) { return w.fs.LockDir(name) }

func (w *Watch) LockExisting(name string) (io.Closer, error) { return w.fs.LockExisting(name) }

func (w *Watch) LockCreate(name string) (io.Closer, error) { return w.fs.LockCreate(name) }

func (w *Watch) Statfs(name string) (DiskSpace, error) { return w.fs.Statfs(name) }

// watchFile is an open file of a Watch.
type watchFile struct {
	w    *Watch
	file File
	path string
}

func (f *watchFile) Read(p []byte) (int, error) { return f.file.Read(p) }

func (f *watchFile) ReadAt(p []byte, off int64) (int, error) { return f.file.ReadAt(p, off) }

func (f *watchFile) Write(p []byte) (int, error) {
	id := f.w.begin("write", f.path)
	defer f.w.end(id)
	return f.file.Write(p)
}

func (f *watchFile) WriteAt(p []byte, off int64) (int, error) {
	id := f.w.begin("write", f.path)
	defer f.w.end(id)
	return f.file.WriteAt(p, off)
}

func (f *watchFile) Truncate(size int64) error { return f.file.Truncate(size) }

func (f *watchFile) Sync() error {
	id := f.w.begin("sync", f.path)
	defer f.w.end(id)
	return f.file.Sync()
}

func (f *watchFile) Stat() (fs.FileInfo, error) { return f.file.Stat() }

func (f *watchFile) Close() error { return f.file.Close() }

// watchDir is an open directory of a Watch.
type watchDir struct {
	w    *Watch
	dir  Dir
	path string
}

func (d *watchDir) Sync() error {
	id := d.w.begin("sync", d.path)
	defer d.w.end(id)
	return d.dir.Sync()
}

func (d *watchDir) Close() error { return d.dir.Close() }
