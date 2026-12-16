//go:build osmiatest

package vfs_test

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
)

// sleep waits for d of the virtual time of the bubble of t.
func sleep(t *testing.T, d time.Duration) {
	//testcheck:allow only tests in a bubble of testing/synctest call sleep, so the limit is virtual time
	ctx, cancel := context.WithTimeout(t.Context(), d)
	defer cancel()
	<-ctx.Done()
}

// stalls records the errors that a Watch reports.
type stalls struct {
	mu   sync.Mutex
	errs []error
}

func (s *stalls) stalled(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errs = append(s.errs, err)
}

func (s *stalls) got() []error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]error(nil), s.errs...)
}

// blocker is an Injector that makes each operation of one class wait until
// release is closed. Then the operation runs.
type blocker struct {
	class   vfs.Class
	release chan struct{}
}

func (b *blocker) inject(class vfs.Class, _ string) error {
	if class == b.class {
		<-b.release
	}
	return nil
}

// watchCalls are the calls that a Watch measures, on a file /f and on the
// directory /.
var watchCalls = []struct {
	name  string
	class vfs.Class
	op    string
	path  string
	call  func(f vfs.File, d vfs.Dir) error
}{
	{"Write", vfs.ClassWrite, "write", "/f", func(f vfs.File, _ vfs.Dir) error {
		_, err := f.Write([]byte("x"))
		return err
	}},
	{"WriteAt", vfs.ClassWrite, "write", "/f", func(f vfs.File, _ vfs.Dir) error {
		_, err := f.WriteAt([]byte("x"), 1)
		return err
	}},
	{"File.Sync", vfs.ClassSync, "sync", "/f", func(f vfs.File, _ vfs.Dir) error { return f.Sync() }},
	{"Dir.Sync", vfs.ClassSync, "sync", "/", func(_ vfs.File, d vfs.Dir) error { return d.Sync() }},
}

// openWatched makes the file /f on a disk in memory. It opens the file and
// the directory / through a Watch that reports to s, of a Fault of that disk
// that asks inject.
func openWatched(t *testing.T, inject vfs.Injector, s *stalls) (vfs.File, vfs.Dir) {
	t.Helper()
	mem := vfs.NewMem()
	writeFile(t, mem, "/f", "abc", true)
	w := vfs.NewWatch(vfs.NewFault(mem, inject), vfs.StallLimit, clock.Monotonic, s.stalled)
	t.Cleanup(w.Close)
	f, err := w.OpenReadWrite("/f")
	must(t, err)
	t.Cleanup(func() { closeFile(t, f) })
	d, err := w.OpenDir("/")
	must(t, err)
	t.Cleanup(func() { closeFile(t, d) })
	return f, d
}

func TestWatchReportsACallThatDoesNotReturnWithinTheLimit(t *testing.T) {
	for _, c := range watchCalls {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &blocker{class: c.class, release: make(chan struct{})}
				s := &stalls{}
				f, d := openWatched(t, b.inject, s)
				done := make(chan error, 1)
				go func() { done <- c.call(f, d) }()

				sleep(t, vfs.StallLimit-time.Nanosecond)
				synctest.Wait()
				if got := s.got(); len(got) != 0 {
					t.Fatalf("the Watch reported %v before the limit", got)
				}
				sleep(t, time.Nanosecond)
				synctest.Wait()
				got := s.got()
				if len(got) != 1 || !errors.Is(got[0], vfs.ErrStalled) {
					t.Fatalf("the Watch reported %v at the limit, want one error of ErrStalled", got)
				}
				var pe *fs.PathError
				if !errors.As(got[0], &pe) || pe.Op != c.op || pe.Path != c.path || !strings.Contains(got[0].Error(), vfs.StallLimit.String()) {
					t.Errorf("the Watch reported %q, want the operation %s on %s and the limit %s", got[0], c.op, c.path, vfs.StallLimit)
				}

				// The call goes on, and returns its own result.
				close(b.release)
				if err := <-done; err != nil {
					t.Errorf("the call returned %v after the release, want nil", err)
				}
				if got := s.got(); len(got) != 1 {
					t.Errorf("the Watch reported %v, want one report", got)
				}
			})
		})
	}
}

func TestWatchDoesNotReportACallThatReturnsWithinTheLimit(t *testing.T) {
	for _, c := range watchCalls {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := &blocker{class: c.class, release: make(chan struct{})}
				s := &stalls{}
				f, d := openWatched(t, b.inject, s)
				done := make(chan error, 1)
				go func() { done <- c.call(f, d) }()
				sleep(t, vfs.StallLimit-time.Nanosecond)
				close(b.release)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				// The limit of the call passes long after it returned.
				sleep(t, 2*vfs.StallLimit)
				synctest.Wait()
				if got := s.got(); len(got) != 0 {
					t.Errorf("the Watch reported %v for a call that returned within the limit", got)
				}
			})
		})
	}
}

func TestWatchReturnsTheFailureOfTheCall(t *testing.T) {
	for _, c := range watchCalls {
		t.Run(c.name, func(t *testing.T) {
			s := &stalls{}
			fail := func(class vfs.Class, _ string) error {
				if class == c.class {
					return syscall.EIO
				}
				return nil
			}
			f, d := openWatched(t, fail, s)
			if err := c.call(f, d); !errors.Is(err, syscall.EIO) {
				t.Errorf("the call returned %v, want EIO", err)
			}
			if got := s.got(); len(got) != 0 {
				t.Errorf("the Watch reported %v for a call that failed", got)
			}
		})
	}
}

func TestWatchReportsEachCallInFlightAtItsOwnLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &blocker{class: vfs.ClassWrite, release: make(chan struct{})}
		s := &stalls{}
		f, _ := openWatched(t, b.inject, s)
		done := make(chan error, 2)
		write := func() {
			_, err := f.Write([]byte("x"))
			done <- err
		}
		go write()
		const later = 10 * time.Second
		sleep(t, later)
		// The second call begins while the watchdog waits for the limit of
		// the first.
		go write()

		sleep(t, vfs.StallLimit-later)
		synctest.Wait()
		if got := s.got(); len(got) != 1 {
			t.Fatalf("at the limit of the first call, the Watch reported %v, want one report", got)
		}
		sleep(t, later-time.Nanosecond)
		synctest.Wait()
		if got := s.got(); len(got) != 1 {
			t.Fatalf("before the limit of the second call, the Watch reported %v, want one report", got)
		}
		sleep(t, time.Nanosecond)
		synctest.Wait()
		if got := s.got(); len(got) != 2 {
			t.Fatalf("at the limit of the second call, the Watch reported %v, want two reports", got)
		}

		close(b.release)
		for range 2 {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
		sleep(t, 2*vfs.StallLimit)
		synctest.Wait()
		if got := s.got(); len(got) != 2 {
			t.Errorf("after the calls returned, the Watch reported %v, want the two reports only", got)
		}
	})
}

func TestWatchReportsNothingAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := &blocker{class: vfs.ClassSync, release: make(chan struct{})}
		s := &stalls{}
		mem := vfs.NewMem()
		writeFile(t, mem, "/f", "abc", true)
		w := vfs.NewWatch(vfs.NewFault(mem, b.inject), vfs.StallLimit, clock.Monotonic, s.stalled)
		f, err := w.OpenReadWrite("/f")
		must(t, err)
		defer closeFile(t, f)
		done := make(chan error, 1)
		go func() { done <- f.Sync() }()
		synctest.Wait()

		// Close ends the watchdog, which waits for the limit of the sync.
		w.Close()
		sleep(t, 2*vfs.StallLimit)
		synctest.Wait()
		if got := s.got(); len(got) != 0 {
			t.Errorf("the Watch reported %v after Close", got)
		}
		close(b.release)
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
}
