package commitlog

import (
	"errors"
	"io"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/journal"
	"github.com/osmiadb/osmia/internal/journal/journaltest"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// TestCheckpointRotationDoesNotBlockSegmentInstall proves that Checkpointed
// never holds Remover.sem while waiting on rotation completion: while
// s1.Checkpointed(1) waits on <-rotateDone, the writer starts segment 4,
// installs it through reclaim.Remover (acquiring Remover.sem), and completes
// rotation while concurrent reads and appends proceed without blocking.
func TestCheckpointRotationDoesNotBlockSegmentInstall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := vfs.NewMem()
		rotEntered := make(chan struct{})
		rotRelease := make(chan struct{})
		releaseOnce := sync.OnceFunc(func() { close(rotRelease) })
		defer releaseOnce()

		var armMu sync.Mutex
		armed := false
		fsys := hookFS(mem, func(op, path string) error {
			if op != opSync || filepath.Ext(path) != tmpSuffix {
				return nil
			}
			armMu.Lock()
			hold := armed
			if hold {
				armed = false
			}
			armMu.Unlock()
			if hold {
				close(rotEntered)
				<-rotRelease
			}
			return nil
		})

		c := mustOpen(t, fsys, Options{SegmentSize: 1 << 20})
		s0 := mustShard(t, c, "shard_0")
		s1 := mustShard(t, c, "shard_1")
		s2 := mustShard(t, c, "shard_2")

		// Pre-register all three shards in the newest segment header and clear
		// earlier segments so segA holds only s0#2 and s1#2 while segB holds
		// s2#2.
		appendCommitted(t, s0, payload("s0", 1))
		appendCommitted(t, s1, payload("s1", 1))
		appendCommitted(t, s2, payload("s2", 1))
		if err := s0.Checkpointed(1); err != nil {
			t.Fatalf("s0.Checkpointed(1): %v", err)
		}
		if err := s1.Checkpointed(1); err != nil {
			t.Fatalf("s1.Checkpointed(1): %v", err)
		}
		if err := s2.Checkpointed(1); err != nil {
			t.Fatalf("s2.Checkpointed(1): %v", err)
		}

		appendCommitted(t, s0, payload("s0", 2))
		appendCommitted(t, s1, payload("s1", 2))
		// Checkpoint s0(2) rotates to segB; segA remains pinned by s1#2.
		if err := s0.Checkpointed(2); err != nil {
			t.Fatalf("s0.Checkpointed(2): %v", err)
		}
		// Write s2#2 into segB (already in header, so no rotation) so
		// PendingBytes > 0 and reads on s2 stay live while s1 rotates.
		appendCommitted(t, s2, payload("s2", 2))

		// Hold the sync of the next .tmp segment so s1.Checkpointed(2) stays
		// blocked waiting on rotation completion before reclaiming segA.
		armMu.Lock()
		armed = true
		armMu.Unlock()

		cpErr := make(chan error, 1)
		go func() { cpErr <- s1.Checkpointed(2) }()
		<-rotEntered

		// While s1.Checkpointed(2) waits on rotation, reads, metadata queries,
		// and appends on another shard must not deadlock.
		if got := s0.CommittedLSN(); got != 2 {
			t.Errorf("s0.CommittedLSN = %d while rotation blocked, want 2", got)
		}
		if c.PendingBytes() <= 0 {
			t.Errorf("PendingBytes = %d while rotation blocked, want > 0", c.PendingBytes())
		}
		checkCollected(t, collect(t, s2, 1), 1, payloads("s2", 2, 2))
		lsn3 := mustAppend(t, s2, payload("s2", 3))
		synctest.Wait()

		releaseOnce()
		if err := <-cpErr; err != nil {
			t.Fatalf("s1.Checkpointed(2): %v", err)
		}
		if err := s2.WaitCommitted(t.Context(), at(lsn3)); err != nil {
			t.Fatalf("s2.WaitCommitted(%d): %v", lsn3, err)
		}
		if err := s2.Checkpointed(3); err != nil {
			t.Fatalf("s2.Checkpointed(3): %v", err)
		}
		if segs := segments(t, mem); len(segs) != 1 {
			t.Fatalf("surviving segments = %v, want 1 segment after rotation and reclaim", segs)
		}
		mustClose(t, c)

		c = mustOpen(t, mem, Options{SegmentSize: 1 << 20})
		for id, want := range map[ids.ShardID]logentry.LSN{"shard_0": 2, "shard_1": 2, "shard_2": 3} {
			if got := mustShard(t, c, id).CommittedLSN(); got != want {
				t.Errorf("reopened %s CommittedLSN = %d, want %d", id, got, want)
			}
		}
	})
}

// TestConcurrentCheckpointReadAppendClose exercises concurrent appends,
// checkpoints, frame scans, shard scans, Run, and Close under -race.
func TestConcurrentCheckpointReadAppendClose(t *testing.T) {
	mem := vfs.NewMem()
	c := mustOpen(t, mem, Options{SegmentSize: 96})
	shardIDs := []ids.ShardID{"shard_0", "shard_1", "shard_2", "shard_3"}
	shards := make([]*ShardLog, len(shardIDs))
	committed := make([]atomic.Uint64, len(shardIDs))
	for i, id := range shardIDs {
		shards[i] = mustShard(t, c, id)
	}

	const warmupEntries = 8
	const maxEntries = 80
	var readyCount atomic.Int32
	warmupDone := make(chan struct{})
	var warmupOnce sync.Once
	stopScan := make(chan struct{})
	var stopScanOnce sync.Once

	isClosedErr := func(err error) bool {
		return errors.Is(err, journal.ErrClosed)
	}

	// Workers 0..3 append and checkpoint; 4 scans frames; 5 scans shard_0;
	// 6 runs a state machine on shard_0; 7 closes the CommitLog after warmup.
	w := testworkers.Start(len(shards)+4, func(idx int) error {
		switch {
		case idx < len(shards):
			s := shards[idx]
			id := shardIDs[idx]
			for i := 1; i <= maxEntries; i++ {
				ticket, err := s.Append(t.Context(), payload(string(id), i))
				if err != nil {
					if isClosedErr(err) {
						return nil
					}
					return err
				}
				if i%4 == 0 {
					if err := s.WaitCommitted(t.Context(), ticket); err != nil {
						if isClosedErr(err) {
							return nil
						}
						return err
					}
					committed[idx].Store(uint64(ticket.LSN()))
					if i == warmupEntries && readyCount.Add(1) == int32(len(shards)) {
						warmupOnce.Do(func() { close(warmupDone) })
					}
					// Keep shard_0 uncheckpointed so the Run worker can apply
					// all its committed entries from LSN 1.
					if idx != 0 {
						cpLSN := ticket.LSN() - 2
						if err := s.Checkpointed(cpLSN); err != nil && !isClosedErr(err) {
							return err
						}
					}
				}
			}
			return nil
		case idx == len(shards):
			for {
				select {
				case <-stopScan:
					return nil
				default:
				}
				_ = c.PendingBytes()
				err := c.ScanFrames(t.Context(), func([]FrameEntry) error { return nil })
				if err != nil {
					if isClosedErr(err) || errors.Is(err, journal.ErrDataCorrupted) {
						return nil
					}
					return err
				}
			}
		case idx == len(shards)+1:
			for {
				select {
				case <-stopScan:
					return nil
				default:
				}
				err := c.ScanShard(t.Context(), shardIDs[0], func(logentry.LSN, []byte) error { return nil })
				if err != nil {
					if isClosedErr(err) {
						return nil
					}
					return err
				}
			}
		case idx == len(shards)+2:
			sm := &collector{}
			err := shards[0].Run(t.Context(), sm)
			if err != nil && !isClosedErr(err) {
				return err
			}
			return nil
		default:
			<-warmupDone
			err := c.Close()
			stopScanOnce.Do(func() { close(stopScan) })
			return err
		}
	})
	if err := w.Wait(); err != nil {
		t.Fatalf("concurrent workload failed: %v", err)
	}
	if err := c.Close(); !errors.Is(err, journal.ErrClosed) {
		t.Fatalf("second Close = %v, want ErrClosed", err)
	}

	reopened := mustOpen(t, mem, Options{SegmentSize: 96})
	for i, id := range shardIDs {
		got := mustShard(t, reopened, id).CommittedLSN()
		wantMin := logentry.LSN(committed[i].Load())
		if got < wantMin {
			t.Errorf("reopened %s CommittedLSN = %d, want >= %d", id, got, wantMin)
		}
	}
	// Verify shard_0 entries can be replayed cleanly after concurrent Close.
	s0 := mustShard(t, reopened, shardIDs[0])
	sm := &collector{}
	if err := journaltest.RunTo(t.Context(), s0, sm, s0.CommittedLSN()); err != nil {
		t.Fatalf("reopened shard_0 RunTo: %v", err)
	}
	checkCollected(t, sm.got, 0, payloads(string(shardIDs[0]), 1, int(s0.CommittedLSN())))
}

// TestCloseJoinsAllOwnerErrors verifies that CommitLog.Close aggregates the
// fatal write error, tail writer file close error, reader file close error,
// and directory LOCK close error via errors.Join without dropping any of them.
func TestCloseJoinsAllOwnerErrors(t *testing.T) {
	errFailWrite := errors.New("injected write sync failure")
	errCloseWriter := errors.New("injected writer close failure")
	errCloseReader := errors.New("injected reader close failure")
	errCloseLock := errors.New("injected lock close failure")

	var mu sync.Mutex
	failWriteSync := false
	failCloses := false

	mem := vfs.NewMem()
	wrapFile := func(f vfs.File, err error, onCloseErr error, isWritable bool) (vfs.File, error) {
		if err != nil {
			return nil, err
		}
		return &vfstest.HookFile{
			Base: f,
			OnSync: func(base vfs.File) error {
				mu.Lock()
				fail := isWritable && failWriteSync
				mu.Unlock()
				if fail {
					return errFailWrite
				}
				return base.Sync()
			},
			OnClose: func(base vfs.File) error {
				cerr := base.Close()
				mu.Lock()
				fail := failCloses
				mu.Unlock()
				if fail {
					return errors.Join(cerr, onCloseErr)
				}
				return cerr
			},
		}, nil
	}

	fsys := &vfstest.HookFS{
		Base: mem,
		OnLock: func(base vfs.FS, name string) (io.Closer, error) {
			l, err := base.Lock(name)
			if err != nil {
				return nil, err
			}
			return closerFunc(func() error {
				cerr := l.Close()
				mu.Lock()
				fail := failCloses
				mu.Unlock()
				if fail {
					return errors.Join(cerr, errCloseLock)
				}
				return cerr
			}), nil
		},
		OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Create(name)
			return wrapFile(f, err, errCloseWriter, true)
		},
		OnOpenReadWrite: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.OpenReadWrite(name)
			return wrapFile(f, err, errCloseWriter, true)
		},
		OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
			f, err := base.Open(name)
			return wrapFile(f, err, errCloseReader, false)
		},
	}

	c := mustOpen(t, fsys, Options{})
	s := mustShard(t, c, "shard_0")
	appendCommitted(t, s, payload("s0", 1))
	// Read entry 1 so the segment's reader file is open before Close.
	checkCollected(t, collect(t, s, 0), 0, payloads("s0", 1, 1))

	mu.Lock()
	failWriteSync = true
	mu.Unlock()
	lsn := mustAppend(t, s, payload("s0", 2))
	if err := s.WaitCommitted(t.Context(), at(lsn)); !errors.Is(err, errFailWrite) {
		t.Fatalf("WaitCommitted = %v, want errFailWrite", err)
	}

	mu.Lock()
	failCloses = true
	mu.Unlock()
	err := c.Close()
	for _, tc := range []struct {
		name string
		want error
	}{
		{"write failure", errFailWrite},
		{"writer close", errCloseWriter},
		{"reader close", errCloseReader},
		{"lock close", errCloseLock},
	} {
		if !errors.Is(err, tc.want) {
			t.Errorf("Close() error missing %s (%v): got %v", tc.name, tc.want, err)
		}
	}
}

type closerFunc func() error

func (f closerFunc) Close() error { return f() }
