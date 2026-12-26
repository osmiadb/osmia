//go:build osmiatest

package stream

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func TestCrashWithAppendInterleavedDuringSync(t *testing.T) {
	for _, when := range []string{"before_file_sync", "after_file_sync"} {
		t.Run(when, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var pauseSync atomic.Bool
				entered := make(chan struct{})
				release := make(chan struct{})
				enterOnce := sync.OnceFunc(func() { close(entered) })
				relOnce := sync.OnceFunc(func() { close(release) })
				defer relOnce()

				rec := vfs.NewRecording(vfs.NewMem())
				fsys := &vfstest.HookFS{
					Base: rec,
					OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
						f, err := base.Create(name)
						if err != nil || !strings.HasSuffix(name, segmentName(0, 0)) {
							return f, err
						}
						return &vfstest.HookFile{
							Base: f,
							OnSync: func(base vfs.File) error {
								if pauseSync.CompareAndSwap(true, false) {
									if when == "after_file_sync" {
										if err := base.Sync(); err != nil {
											return err
										}
										enterOnce()
										<-release
										return nil
									}
									enterOnce()
									<-release
								}
								return base.Sync()
							},
						}, nil
					},
				}

				// Fit four 2-byte records per segment so e3 grows seg0 and e4
				// rolls over into seg1.
				opts := Options{SegmentSize: 32 + 4*18}
				s := mustOpenMem(t, fsys, opts)
				appended := map[logentry.StreamID][]string{}
				add := func(id logentry.StreamID, evs ...string) {
					t.Helper()
					pos := logentry.StreamPos(len(appended[id]))
					raw := make([][]byte, len(evs))
					for i, ev := range evs {
						raw[i] = []byte(ev)
					}
					if err := s.Append(id, pos, raw); err != nil {
						t.Fatalf("Append(%d, %d): %v", id, pos, err)
					}
					appended[id] = append(appended[id], evs...)
				}
				type crashCP struct {
					boundary int
					lsn      logentry.LSN
					roots    map[logentry.StreamID]StreamRoot
					events   map[logentry.StreamID][]string
				}
				snapshot := func(lsn logentry.LSN) crashCP {
					roots := map[logentry.StreamID]StreamRoot{}
					events := map[logentry.StreamID][]string{}
					for _, id := range s.Streams() {
						if r, ok := s.Root(id); ok {
							roots[id] = r
						}
					}
					for id, evs := range appended {
						events[id] = slices.Clone(evs)
					}
					return crashCP{lsn: lsn, roots: roots, events: events}
				}
				checkpoints := []crashCP{{boundary: 0, roots: map[logentry.StreamID]StreamRoot{}}}
				lsn := logentry.LSN(0)
				nextLSN := func() logentry.LSN { lsn++; return lsn }

				add(1, "e0", "e1")
				nextLSN()
				if err := s.Sync(); err != nil {
					t.Fatalf("initial Sync: %v", err)
				}
				cp0 := snapshot(lsn)
				cp0.boundary = len(rec.Ops())
				checkpoints = append(checkpoints, cp0)

				// Dirty seg0, then pause Sync around seg0.w.Sync while another
				// goroutine grows seg0, rolls over into seg1, and creates stream 2.
				add(1, "e2")
				nextLSN()
				cpBefore := snapshot(lsn)
				pauseSync.Store(true)
				var syncErr error
				w := testworkers.Start(2, func(i int) error {
					if i == 0 {
						syncErr = s.Sync()
						return nil
					}
					<-entered
					if err := s.Append(1, 3, [][]byte{[]byte("e3")}); err != nil {
						return fmt.Errorf("interleaved Append(1, 3): %w", err)
					}
					if err := s.Append(1, 4, [][]byte{[]byte("e4")}); err != nil {
						return fmt.Errorf("interleaved Append(1, 4): %w", err)
					}
					if err := s.Append(2, 0, [][]byte{[]byte("f0")}); err != nil {
						return fmt.Errorf("interleaved Append(2, 0): %w", err)
					}
					return nil
				})
				<-entered
				synctest.Wait()
				relOnce()
				if err := w.Wait(); err != nil {
					t.Fatal(err)
				}
				if syncErr != nil {
					t.Fatalf("interleaved Sync: %v", syncErr)
				}
				if !s.meta.streams[1].segments[0].dirty {
					t.Fatal("seg0 cleared dirty despite interleaved Append during Sync")
				}
				appended[1] = append(appended[1], "e3", "e4")
				appended[2] = append(appended[2], "f0")
				cpBefore.boundary = len(rec.Ops())
				checkpoints = append(checkpoints, cpBefore)

				// Second Sync must make e3, e4, and stream 2 durable.
				if err := s.Sync(); err != nil {
					t.Fatalf("second Sync: %v", err)
				}
				cp2 := snapshot(lsn)
				cp2.boundary = len(rec.Ops())
				checkpoints = append(checkpoints, cp2)

				// Drop stream 2 and reuse its ID, then reclaim and sync.
				if err := s.Delete(2, nextLSN(), true, false, nil); err != nil {
					t.Fatalf("Delete drop stream 2: %v", err)
				}
				delete(appended, 2)
				add(2, "g0")
				if err := s.Reclaim(cp2.lsn, 1<<62); err != nil {
					t.Fatalf("Reclaim: %v", err)
				}
				if err := s.Sync(); err != nil {
					t.Fatalf("third Sync: %v", err)
				}
				cp3 := snapshot(lsn)
				cp3.boundary = len(rec.Ops())
				checkpoints = append(checkpoints, cp3)
				if err := s.Reclaim(cp3.lsn, 1<<62); err != nil {
					t.Fatalf("Reclaim moved stream 2: %v", err)
				}
				cp4 := snapshot(lsn)
				cp4.boundary = len(rec.Ops())
				checkpoints = append(checkpoints, cp4)

				if err := s.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}

				ops := len(rec.Ops())
				for b := range ops + 1 {
					cp := checkpoints[0]
					for _, c := range checkpoints {
						if c.boundary <= b {
							cp = c
						}
					}
					disk, err := rec.Crash(b, vfs.LoseUnsynced)
					if err != nil {
						t.Fatalf("Crash(%d): %v", b, err)
					}
					if err := Cut(disk, "streams", cp.roots, cp.lsn); err != nil {
						t.Fatalf("boundary %d/%d: Cut: %v", b, ops, err)
					}
					after, err := Open(disk, "streams", cp.roots, opts)
					if err != nil {
						t.Fatalf("boundary %d/%d: Open: %v", b, ops, err)
					}
					for id, root := range cp.roots {
						want := make([]string, 0, root.End)
						for pos := range root.End {
							if !root.Deleted.Contains(uint64(pos)) {
								want = append(want, cp.events[id][pos])
							}
						}
						if got := scanAll(t, after, id); !slices.Equal(got, want) {
							t.Fatalf("boundary %d/%d stream %d: got %q, want %q", b, ops, id, got, want)
						}
					}
					if got := len(after.Streams()); got != len(cp.roots) {
						t.Fatalf("boundary %d/%d: streams=%d, want %d", b, ops, got, len(cp.roots))
					}
					if err := after.Close(); err != nil {
						t.Fatalf("boundary %d/%d: Close: %v", b, ops, err)
					}
				}
			})
		})
	}
}

// TestCloseRefusesAppendBeforeFinalSync proves that Append called while Close
// is blocked in its final segment Sync returns ErrClosed immediately and no
// acknowledged event is lost after a crash (F1).
func TestCloseRefusesAppendBeforeFinalSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rec := vfs.NewRecording(vfs.NewMem())
		var blockSync atomic.Bool
		entered := make(chan struct{})
		release := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(entered) })
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()

		fsys := &vfstest.HookFS{
			Base: rec,
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Create(name)
				if err != nil {
					return nil, err
				}
				return &vfstest.HookFile{Base: f, OnSync: func(base vfs.File) error {
					if blockSync.CompareAndSwap(true, false) {
						enterOnce()
						<-release
					}
					return base.Sync()
				}}, nil
			},
		}
		s := mustOpenMem(t, fsys, Options{SegmentSize: 1024})
		if err := s.Append(1, 0, [][]byte{[]byte("e0")}); err != nil {
			t.Fatal(err)
		}
		blockSync.Store(true)
		appendDone := make(chan struct{})
		var closeErr, appendErr error
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				closeErr = s.Close()
				return nil
			}
			<-entered
			appendErr = s.Append(1, 1, [][]byte{[]byte("e1")})
			close(appendDone)
			return nil
		})
		<-entered
		synctest.Wait()
		select {
		case <-appendDone:
		default:
			relOnce()
			_ = w.Wait()
			t.Fatal("Append blocked while Close was in final Sync")
		}
		relOnce()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if closeErr != nil {
			t.Fatalf("Close: %v", closeErr)
		}
		if !errors.Is(appendErr, ErrClosed) {
			t.Fatalf("Append during Close final Sync = %v, want ErrClosed", appendErr)
		}
		disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		roots := map[logentry.StreamID]StreamRoot{1: {End: 1}}
		if err := Cut(disk, "streams", roots, 1); err != nil {
			t.Fatalf("Cut after crash: %v", err)
		}
		after, err := Open(disk, "streams", roots, Options{SegmentSize: 1024})
		if err != nil {
			t.Fatalf("Open after crash: %v", err)
		}
		if got := scanAll(t, after, 1); !slices.Equal(got, []string{"e0"}) {
			t.Fatalf("after crash stream 1 = %q, want [e0]", got)
		}
		if err := after.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

// TestRemovalAdvancesDirGenerationsDurably crashes with LoseUnsynced right
// after Reclaim removes a dropped stream directory (M21) or a previous
// compaction file (M23) and confirms Open sees the removal durably.
func TestRemovalAdvancesDirGenerationsDurably(t *testing.T) {
	t.Run("dropped_stream_removal_syncs_root_dir", func(t *testing.T) {
		rec := vfs.NewRecording(vfs.NewMem())
		s := mustOpenMem(t, rec, Options{SegmentSize: 1024})
		if err := errors.Join(
			s.Append(1, 0, [][]byte{[]byte("e0")}),
			s.Sync(),
			s.Delete(1, 2, true, false, nil),
			s.Reclaim(2, 1<<62),
		); err != nil {
			t.Fatal(err)
		}
		disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		after, err := Open(disk, "streams", nil, Options{SegmentSize: 1024})
		if err != nil {
			t.Fatalf("Open after crash saw unsynced dropped stream directory: %v", err)
		}
		if err := after.Close(); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("prev_removal_syncs_stream_dir", func(t *testing.T) {
		rec := vfs.NewRecording(vfs.NewMem())
		opts := Options{SegmentSize: 32 + 10*18}
		s := mustOpenMem(t, rec, opts)
		var evs [][]byte
		for i := range 12 {
			evs = append(evs, fmt.Appendf(nil, "%02d", i))
		}
		if err := errors.Join(
			s.Append(1, 0, evs),
			s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 7}}),
			s.Sync(),
			s.Reclaim(4, 5),
			s.Reclaim(4, 1<<62),
		); err != nil {
			t.Fatal(err)
		}
		root, ok := s.Root(1)
		if !ok {
			t.Fatal("missing root for stream 1")
		}
		disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
		if err != nil {
			t.Fatal(err)
		}
		after, err := Open(disk, "streams", map[logentry.StreamID]StreamRoot{1: root}, opts)
		if err != nil {
			t.Fatalf("Open after crash saw unsynced prev file: %v", err)
		}
		if err := after.Close(); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
