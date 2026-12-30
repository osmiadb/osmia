//go:build osmiatest

package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/logging"
	"github.com/osmiadb/osmia/internal/process/halt"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// kvSyncFails returns a disk on the disk of the operating system on which
// each sync of a file of the KV Store under dir fails with errDisk while
// failing is true.
func kvSyncFails(dir string, failing *atomic.Bool, errDisk error) vfs.FS {
	kvDir := filepath.Join(ShardDir(dir, DefaultShardID), "kv")
	return vfs.NewFault(vfs.OS{}, func(class vfs.Class, path string) error {
		if failing.Load() && class == vfs.ClassSync && strings.HasPrefix(path, kvDir) {
			return errDisk
		}
		return nil
	})
}

// A checkpoint at the stop that cannot be made durable fails Close with the
// mark of a failed write, so the server stops with write_failed. The WAL
// keeps the entries, and the next node applies them again.
func TestCloseFailsWhenTheCheckpointFails(t *testing.T) {
	const n = 5
	errDisk := errors.New("the disk failed")
	h, _, _ := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	var failing atomic.Bool
	opts := Options{FS: kvSyncFails(dir, &failing, errDisk), Dir: dir, Clock: clock.Real{}, Stop: h.Stop}
	s, err := Open(withExecutor(t, opts))
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	appendCommitted(t, s, 0, n)
	failing.Store(true)
	err = s.Close(t.Context(), true)
	if !errors.Is(err, errDisk) || !errors.Is(err, diskerr.ErrWriteFailed) {
		t.Fatalf("Close = %v, want an error with %v and %v", err, errDisk, diskerr.ErrWriteFailed)
	}
	if got := halt.Record(err).Event(); got != "write_failed" {
		t.Errorf("the stop of the failed checkpoint writes the line of %s, want write_failed", got)
	}

	failing.Store(false)
	s, err = Open(withExecutor(t, opts))
	if err != nil {
		t.Fatalf("open the node again: %v", err)
	}
	if err := s.Close(t.Context(), true); err != nil {
		t.Fatalf("close the node again: %v", err)
	}
	s, err = Open(withExecutor(t, opts))
	if err != nil {
		t.Fatalf("open the node a third time: %v", err)
	}
	if s.global.saved != n {
		t.Errorf("the node starts at LSN %d, want the checkpoint at LSN %d", s.global.saved, n)
	}
	if err := s.Close(t.Context(), true); err != nil {
		t.Fatalf("close the node a third time: %v", err)
	}
}

// The KV Store writes its data to the disk in its background work. When such
// a write fails while the Journal passes no entry to the State Machine, no
// call returns the error. The next step of the task of the store reports the
// failure, which stops the process through the stop function, with
// write_failed, and the store does not try the write again.
func TestTheNodeStopsWhenTheTablesFailWhileNoEntryIsApplied(t *testing.T) {
	errDisk := errors.New("the disk failed")
	// The first write of a new data file or value file of the tables, which
	// the first flush makes, waits in the disk until release closes, and
	// then fails. The tables write each such file under a temporary name,
	// and the manifest under a name with .manifest.
	started, release := make(chan struct{}), make(chan struct{})
	var failed atomic.Int64
	tables := filepath.Join(ShardDir("", DefaultShardID), "kv")
	fsys := vfs.NewFault(vfs.OS{}, func(class vfs.Class, path string) error {
		newFile := strings.HasSuffix(filepath.Dir(path), tables) && strings.HasSuffix(path, ".tmp") && !strings.Contains(filepath.Base(path), ".manifest")
		if class == vfs.ClassWrite && newFile {
			if failed.Add(1) == 1 {
				close(started)
			}
			<-release
			return errDisk
		}
		return nil
	})
	var buf bytes.Buffer
	stopped := make(chan int, 8)
	h := halt.New(logging.New(&buf, slog.LevelInfo), func(code int) { stopped <- code })
	s, err := Open(withExecutor(t, Options{FS: fsys, Dir: filepath.Join(t.TempDir(), "data"), Clock: clock.Real{}, Stop: h.Stop}))
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	// The Journal stops passing entries, and the checkpoint task stops,
	// so that only the test calls the State Machine, and no call runs when
	// the write fails.
	stopBackground(t, s)
	// Each entry has one put of 1 MiB. The Table / State layer freezes its
	// memtable at the first write after the memtable is full, and its
	// stage flushes it. It makes a write wait only when the next
	// memtable is full too, so each Apply returns.
	value := make([]byte, 1<<20)
	for i := range storagefixed.MemtableSize/int64(len(value)) + 1 {
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: ids.StampOf(time.Unix(int64(i), 0)),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: fmt.Appendf(nil, "k%d", i), Value: value}},
		})
		if err != nil {
			t.Fatalf("encode entry %d: %v", i, err)
		}
		if err := s.global.machine.Apply(logentry.LSN(i+1), data); err != nil {
			t.Fatalf("apply entry %d: %v", i, err)
		}
	}
	<-started
	select {
	case code := <-stopped:
		t.Fatalf("the process stopped with the exit code %d before the disk failed", code)
	default:
	}
	close(release)
	s.o.Executor.RunUntilQuiet()
	if len(stopped) == 0 {
		t.Fatal("the process did not stop after the write of the tables failed")
	}
	if code := <-stopped; code != 1 {
		t.Errorf("the stop has the exit code %d, want 1", code)
	}
	if got := buf.String(); !strings.Contains(got, `"event":"write_failed"`) || !strings.Contains(got, tables) {
		t.Errorf("the stop wrote %q, want a line of write_failed with the file of the tables", got)
	}
	for _, sh := range s.shards {
		if err := sh.log.Close(); err != nil {
			t.Errorf("close shard %q journal: %v", sh.id, err)
		}
	}
	if err := s.cluster.Close(); err != nil {
		t.Errorf("close the CommitLog: %v", err)
	}
	for _, sh := range s.shards {
		cerr := sh.machine.Close()
		if sh == s.global {
			if !errors.Is(cerr, errDisk) || !errors.Is(cerr, diskerr.ErrWriteFailed) {
				t.Errorf("close the State Machine = %v, want an error with %v and %v", cerr, errDisk, diskerr.ErrWriteFailed)
			}
		} else if cerr != nil {
			t.Errorf("close shard %q State Machine = %v", sh.id, cerr)
		}
	}
	if err := s.ref.Close(); err != nil {
		t.Errorf("close the projection of the SHARED tables: %v", err)
	}
	if err := s.pool.Close(); err != nil {
		t.Errorf("close the KV pool: %v", err)
	}
	if n := len(stopped); n != 0 {
		t.Errorf("the process stopped %d times, want 1", 1+n)
	}
	if n := failed.Load(); n != 1 {
		t.Errorf("the disk failed %d writes, want 1: the layer tried the failed write again", n)
	}
}

// A checkpoint while the node runs that cannot be made durable stops the
// process with write_failed, and Failed receives the error of the stop. The
// WAL keeps the entries, and the next node applies them again.
func TestTheNodeStopsWhenACheckpointWhileItRunsFails(t *testing.T) {
	errDisk := errors.New("the disk failed")
	h, buf, codes := testHalter()
	dir := filepath.Join(t.TempDir(), "data")
	var failing atomic.Bool
	entries, size := sizedEntries(t, 4)
	opts := Options{FS: kvSyncFails(dir, &failing, errDisk), Dir: dir, Clock: clock.Real{}, Stop: h.Stop, CheckpointAmount: 4 * size}
	s, err := Open(withExecutor(t, opts))
	if err != nil {
		t.Fatalf("open the node: %v", err)
	}
	failing.Store(true)
	applyEach(t, s, entries)
	s.o.Executor.RunUntilQuiet()
	stopErr := <-s.Failed()
	if !errors.Is(stopErr, errDisk) || !errors.Is(stopErr, diskerr.ErrWriteFailed) {
		t.Errorf("Failed received %v, want an error with %v and %v", stopErr, errDisk, diskerr.ErrWriteFailed)
	}
	if got := *codes; len(got) == 0 || got[0] != 1 {
		t.Errorf("the exit codes are %v, want 1 first", got)
	}
	if !strings.Contains(buf.String(), `"event":"write_failed"`) {
		t.Errorf("the stop wrote %q, want a line of write_failed", buf.String())
	}
	if err := s.Close(t.Context(), true); !errors.Is(err, errDisk) {
		t.Errorf("Close after the stop = %v, want an error with %v", err, errDisk)
	}

	failing.Store(false)
	s, err = Open(withExecutor(t, opts))
	if err != nil {
		t.Fatalf("open the node again: %v", err)
	}
	<-s.global.machine.Views().Wait(s.global.log.CommittedLSN())
	got, err := s.global.machine.Digest()
	if err != nil {
		t.Fatalf("digest of the state: %v", err)
	}
	if want := digestOf(t, entries); got != want {
		t.Errorf("the state after the restart has the digest %s, want %s", got, want)
	}
	if err := s.Close(t.Context(), true); err != nil {
		t.Fatalf("close the node again: %v", err)
	}
}

// appendCommitted appends the entries from to to-1 to the node s, each
// with one put and the leader time i, and waits for their commit.
func appendCommitted(t *testing.T, s *Node, from, to int) {
	t.Helper()
	var last logentry.Ticket
	for i := from; i < to; i++ {
		data, err := logentry.EncodeEntry(logentry.Entry{
			LeaderTime: ids.StampOf(time.Unix(int64(i), 0)),
			Mutations:  []logentry.Mutation{logentry.TablePut{Key: fmt.Appendf(nil, "k%d", i), Value: []byte("v")}},
		})
		if err != nil {
			t.Fatalf("encode entry %d: %v", i, err)
		}
		last = journaltest.MustAppend(t, t.Context(), s.global.log, data)
	}
	if err := s.global.log.WaitCommitted(t.Context(), last); err != nil {
		t.Fatalf("wait for the commit of LSN %d: %v", last.LSN(), err)
	}
}

// A checkpoint at its time that cannot be made durable stops the process
// with write_failed. The WAL keeps the entries, and the next node applies
// them again.
func TestTheNodeStopsWhenACheckpointAtItsTimeFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errDisk := errors.New("the disk failed")
		h, buf, codes := testHalter()
		mem := vfs.NewMem()
		var failing atomic.Bool
		kvDir := path.Join(ShardDir(boundDir, DefaultShardID), "kv")
		fsys := vfs.NewFault(mem, func(class vfs.Class, name string) error {
			if failing.Load() && class == vfs.ClassSync && strings.HasPrefix(name, kvDir) {
				return errDisk
			}
			return nil
		})
		clk := clock.NewVirtual(clock.Real{})
		opts := Options{FS: fsys, Dir: boundDir, Clock: clk, Stop: h.Stop}
		s, err := Open(withExecutor(t, opts))
		if err != nil {
			t.Fatalf("open the node: %v", err)
		}
		entries, _ := sizedEntries(t, 3)
		applyEach(t, s, entries)
		failing.Store(true)
		backgroundtest.RunFor(t, s.o.Executor, clk, checkpointTime)
		if got := *codes; len(got) != 1 || got[0] != 1 {
			t.Errorf("the exit codes are %v after the checkpoint at its time failed, want [1]", got)
		}
		if !strings.Contains(buf.String(), `"event":"write_failed"`) {
			t.Errorf("the stop wrote %q, want a line of write_failed", buf.String())
		}
		if s.global.saved != 0 {
			t.Errorf("the last checkpoint is at LSN %d after the failed checkpoint, want none", s.global.saved)
		}
		if err := s.Close(t.Context(), false); !errors.Is(err, errDisk) {
			t.Errorf("Close after the stop = %v, want an error with %v", err, errDisk)
		}

		failing.Store(false)
		s, err = Open(withExecutor(t, opts))
		if err != nil {
			t.Fatalf("open the node again: %v", err)
		}
		<-s.global.machine.Views().Wait(s.global.log.CommittedLSN())
		got, err := s.global.machine.Digest()
		if err != nil {
			t.Fatalf("digest of the state: %v", err)
		}
		if want := digestOf(t, entries); got != want {
			t.Errorf("the state after the restart has the digest %s, want %s", got, want)
		}
		if err := s.Close(t.Context(), true); err != nil {
			t.Fatalf("close the node again: %v", err)
		}
	})
}

// The WAL writes the frame of an entry in the goroutine of its writer. When
// that write fails after the caller of the commit stopped waiting for it, as
// a client that gives up on its request does, no call returns the error, and
// no later entry may come. The node stops the process all the same, with
// write_failed, and Failed receives the error of the stop. Otherwise a run
// alone that reads the state at that entry would wait for its apply without
// an end, and hold up every other commit.
func TestTheNodeStopsWhenAWriteOfTheWALFailsAfterItsCallerGaveUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		errDisk := errors.New("the disk failed")
		h, buf, codes := testHalter()
		// After armed is set, the next write of a WAL segment waits in the
		// disk until release closes, and then fails.
		var armed atomic.Bool
		release := make(chan struct{})
		walDir := path.Join(boundDir, WALDir)
		fsys := vfs.NewFault(vfs.NewMem(), func(class vfs.Class, name string) error {
			if armed.Load() && class == vfs.ClassWrite && strings.HasPrefix(name, walDir) {
				<-release
				return errDisk
			}
			return nil
		})
		s, err := Open(withExecutor(t, Options{FS: fsys, Dir: boundDir, Clock: clock.Real{}, Stop: h.Stop}))
		if err != nil {
			t.Fatalf("open the node: %v", err)
		}
		entries, _ := sizedEntries(t, 1)
		armed.Store(true)
		ticket := journaltest.MustAppend(t, t.Context(), s.global.log, entries[0])
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := s.global.log.WaitCommitted(ctx, ticket); !errors.Is(err, context.Canceled) {
			t.Fatalf("WaitCommitted with a context that ended = %v, want %v", err, context.Canceled)
		}
		synctest.Wait()
		if got := *codes; len(got) != 0 {
			t.Fatalf("the exit codes are %v before the write failed, want none", got)
		}

		close(release)
		synctest.Wait()
		if got := *codes; len(got) != 1 || got[0] != 1 {
			t.Errorf("the exit codes are %v after the write of the WAL failed, want [1]", got)
		}
		if !strings.Contains(buf.String(), `"event":"write_failed"`) {
			t.Errorf("the stop wrote %q, want a line of write_failed", buf.String())
		}
		select {
		case stopErr := <-s.Failed():
			if !errors.Is(stopErr, errDisk) || !errors.Is(stopErr, diskerr.ErrWriteFailed) {
				t.Errorf("Failed received %v, want an error with %v and %v", stopErr, errDisk, diskerr.ErrWriteFailed)
			}
		default:
			t.Error("Failed received nothing after the write of the WAL failed")
		}
		if err := s.Close(t.Context(), false); !errors.Is(err, errDisk) {
			t.Errorf("Close after the stop = %v, want an error with %v", err, errDisk)
		}
	})
}
