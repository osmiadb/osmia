package stream

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/diskerr"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

func mustOpenMem(t *testing.T, fsys vfs.FS, opts Options) *Store {
	t.Helper()
	s, err := Open(fsys, "streams", nil, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s
}

func scanAll(t *testing.T, s *Store, id logentry.StreamID) []string {
	t.Helper()
	var got []string
	if err := s.Scan(id, func(_ logentry.StreamPos, ev []byte) error {
		got = append(got, string(ev))
		return nil
	}); err != nil {
		t.Fatalf("Scan(%d): %v", id, err)
	}
	return got
}

func TestSyncDoesNotBlockAppendLenRootAndKeepsGrownSegmentDirty(t *testing.T) {
	t.Run("append_len_root_proceed_and_grown_segment_stays_dirty", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var blockSync atomic.Bool
			entered := make(chan struct{})
			release := make(chan struct{})
			enterOnce := sync.OnceFunc(func() { close(entered) })
			relOnce := sync.OnceFunc(func() { close(release) })
			defer relOnce()

			fsys := &vfstest.HookFS{
				Base: vfs.NewMem(),
				OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
					f, err := base.Create(name)
					if err != nil || !strings.HasSuffix(name, segmentName(0, 0)) {
						return f, err
					}
					return &vfstest.HookFile{
						Base: f,
						OnSync: func(base vfs.File) error {
							if blockSync.CompareAndSwap(true, false) {
								enterOnce()
								<-release
							}
							return base.Sync()
						},
					}, nil
				},
			}
			// Size fits three 2-byte records (header 32 + 3*(12+2+4) = 86).
			// A fourth record rolls into a new segment.
			s := mustOpenMem(t, fsys, Options{SegmentSize: 32 + 3*18})
			if err := s.Append(1, 0, [][]byte{[]byte("e0"), []byte("e1")}); err != nil {
				t.Fatalf("Append initial: %v", err)
			}

			blockSync.Store(true)
			metaDone := make(chan struct{})
			var (
				syncErr error
				gotLen  logentry.StreamPos
				gotRoot StreamRoot
				rootOK  bool
			)
			w := testworkers.Start(2, func(i int) error {
				if i == 0 {
					syncErr = s.Sync()
					return nil
				}
				<-entered
				if err := s.Append(1, 2, [][]byte{[]byte("e2")}); err != nil {
					return fmt.Errorf("concurrent Append(1, 2): %w", err)
				}
				gotLen = s.Len(1)
				gotRoot, rootOK = s.Root(1)
				// Roll over stream 1 to a second segment and create stream 2
				// while the first Sync is still blocked on seg0.
				if err := s.Append(1, 3, [][]byte{[]byte("e3")}); err != nil {
					return fmt.Errorf("concurrent Append(1, 3): %w", err)
				}
				if err := s.Append(2, 0, [][]byte{[]byte("f0")}); err != nil {
					return fmt.Errorf("concurrent Append(2, 0): %w", err)
				}
				close(metaDone)
				return nil
			})
			<-entered
			synctest.Wait()
			select {
			case <-metaDone:
			default:
				relOnce()
				_ = w.Wait()
				t.Fatal("Append, Len, or Root blocked on segment Sync")
			}
			if gotLen != 3 || !rootOK || gotRoot.End != 3 {
				relOnce()
				_ = w.Wait()
				t.Fatalf("Len=%d Root=(%d,%t), want 3 and (3,true)", gotLen, gotRoot.End, rootOK)
			}
			relOnce()
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if syncErr != nil {
				t.Fatalf("first Sync: %v", syncErr)
			}
			seg0 := s.streams[1].segments[0]
			seg1 := s.streams[1].segments[1]
			seg2 := s.streams[2].segments[0]
			if !seg0.dirty {
				t.Fatal("seg0 cleared dirty even though Append grew it during Sync")
			}
			if seg0.w == nil {
				t.Fatal("seg0 writer closed while seg0 remained dirty")
			}
			if !seg1.dirty || !seg2.dirty {
				t.Fatalf("new segments marked clean before next Sync: seg1.dirty=%t seg2.dirty=%t", seg1.dirty, seg2.dirty)
			}
			if !s.streams[1].dirDirty() || !s.streams[2].dirDirty() || !s.rootDirty() {
				t.Fatalf("dir dirty flags cleared early: s1=%t s2=%t root=%t",
					s.streams[1].dirDirty(), s.streams[2].dirDirty(), s.rootDirty())
			}

			if err := s.Sync(); err != nil {
				t.Fatalf("second Sync: %v", err)
			}
			if seg0.dirty || seg1.dirty || seg2.dirty {
				t.Fatalf("segments stayed dirty after second Sync: seg0=%t seg1=%t seg2=%t",
					seg0.dirty, seg1.dirty, seg2.dirty)
			}
			if seg0.w != nil {
				t.Fatal("non-last clean seg0 writer stayed open after second Sync")
			}
			if s.streams[1].dirDirty() || s.streams[2].dirDirty() || s.rootDirty() {
				t.Fatalf("dir dirty flags stayed set after second Sync: s1=%t s2=%t root=%t",
					s.streams[1].dirDirty(), s.streams[2].dirDirty(), s.rootDirty())
			}
			if err := s.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
		})
	})

	t.Run("close_waits_for_blocked_sync", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var blockSync atomic.Bool
			entered := make(chan struct{})
			release := make(chan struct{})
			enterOnce := sync.OnceFunc(func() { close(entered) })
			relOnce := sync.OnceFunc(func() { close(release) })
			defer relOnce()

			fsys := &vfstest.HookFS{
				Base: vfs.NewMem(),
				OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
					f, err := base.Create(name)
					if err != nil || !strings.HasSuffix(name, segmentName(0, 0)) {
						return f, err
					}
					return &vfstest.HookFile{
						Base: f,
						OnSync: func(base vfs.File) error {
							if blockSync.CompareAndSwap(true, false) {
								enterOnce()
								<-release
							}
							return base.Sync()
						},
					}, nil
				},
			}
			s := mustOpenMem(t, fsys, Options{SegmentSize: 1024})
			if err := s.Append(1, 0, [][]byte{[]byte("e0")}); err != nil {
				t.Fatalf("Append: %v", err)
			}

			blockSync.Store(true)
			closeDone := make(chan struct{})
			var syncErr, closeErr error
			w := testworkers.Start(2, func(i int) error {
				if i == 0 {
					syncErr = s.Sync()
					return nil
				}
				<-entered
				closeErr = s.Close()
				close(closeDone)
				return nil
			})
			<-entered
			synctest.Wait()
			select {
			case <-closeDone:
				relOnce()
				_ = w.Wait()
				t.Fatal("Close returned while Sync was blocked")
			default:
			}
			relOnce()
			if err := w.Wait(); err != nil {
				t.Fatal(err)
			}
			if syncErr != nil || closeErr != nil {
				t.Fatalf("Sync=%v Close=%v, want nil", syncErr, closeErr)
			}
			if err := s.Append(1, 1, [][]byte{[]byte("after")}); !errors.Is(err, ErrClosed) {
				t.Fatalf("Append after Close = %v, want ErrClosed", err)
			}
		})
	})
}

func TestRemoveDoesNotBlockAppendLenRootAndCloseWaits(t *testing.T) {
	for _, mode := range []string{"reclaim", "maintain"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var blockRemove atomic.Bool
				entered := make(chan struct{})
				release := make(chan struct{})
				enterOnce := sync.OnceFunc(func() { close(entered) })
				relOnce := sync.OnceFunc(func() { close(release) })
				defer relOnce()

				mem := vfs.NewMem()
				fsys := &vfstest.HookFS{
					Base: mem,
					OnRemove: func(base vfs.FS, name string) error {
						if blockRemove.CompareAndSwap(true, false) {
							enterOnce()
							<-release
						}
						return base.Remove(name)
					},
				}
				opts := Options{SegmentSize: 32 + 2*18}
				if mode == "maintain" {
					opts.Timeline = LiveTimeline{Now: func() time.Duration { return 0 }}
				}
				s := mustOpenMem(t, fsys, opts)
				if err := s.Append(1, 0, [][]byte{[]byte("a0"), []byte("a1"), []byte("a2")}); err != nil {
					t.Fatalf("Append stream 1: %v", err)
				}
				if err := s.Append(2, 0, [][]byte{[]byte("f0")}); err != nil {
					t.Fatalf("Append stream 2: %v", err)
				}
				if err := s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 2}}); err != nil {
					t.Fatalf("Delete: %v", err)
				}
				if err := s.Sync(); err != nil {
					t.Fatalf("Sync: %v", err)
				}
				retiredPath := s.streams[1].segments[0].file.path

				blockRemove.Store(true)
				metaDone := make(chan struct{})
				closeDone := make(chan struct{})
				var (
					reclaimErr error
					closeErr   error
					gotLen     logentry.StreamPos
					gotRoot    StreamRoot
					rootOK     bool
				)
				w := testworkers.Start(3, func(i int) error {
					switch i {
					case 0:
						if mode == "maintain" {
							_, reclaimErr = s.Maintain(4, 1<<62)
						} else {
							reclaimErr = s.Reclaim(4, 1<<62)
						}
						return nil
					case 1:
						<-entered
						if err := s.Append(2, 1, [][]byte{[]byte("f1")}); err != nil {
							return fmt.Errorf("concurrent Append(2, 1): %w", err)
						}
						gotLen = s.Len(2)
						gotRoot, rootOK = s.Root(2)
						close(metaDone)
						return nil
					default:
						<-metaDone
						closeErr = s.Close()
						close(closeDone)
						return nil
					}
				})
				<-entered
				synctest.Wait()
				select {
				case <-metaDone:
				default:
					relOnce()
					_ = w.Wait()
					t.Fatalf("Append, Len, or Root blocked on %s Remove", mode)
				}
				if gotLen != 2 || !rootOK || gotRoot.End != 2 {
					relOnce()
					_ = w.Wait()
					t.Fatalf("Len=%d Root=(%d,%t), want 2 and (2,true)", gotLen, gotRoot.End, rootOK)
				}
				select {
				case <-closeDone:
					relOnce()
					_ = w.Wait()
					t.Fatalf("Close returned while %s Remove was blocked", mode)
				default:
				}
				relOnce()
				if err := w.Wait(); err != nil {
					t.Fatal(err)
				}
				if reclaimErr != nil || closeErr != nil {
					t.Fatalf("%s=%v Close=%v, want nil", mode, reclaimErr, closeErr)
				}
				if _, err := mem.Stat(retiredPath); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("retired segment %s still present after %s: %v", retiredPath, mode, err)
				}
			})
		})
	}
}

func TestAppendToDroppedStreamWaitsForRemoveAll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var blockRemove atomic.Bool
		entered := make(chan struct{})
		release := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(entered) })
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()

		mem := vfs.NewMem()
		fsys := &vfstest.HookFS{
			Base: mem,
			OnRemove: func(base vfs.FS, name string) error {
				if strings.Contains(name, formatNumber(1)) && blockRemove.CompareAndSwap(true, false) {
					enterOnce()
					<-release
				}
				return base.Remove(name)
			},
		}
		s := mustOpenMem(t, fsys, Options{SegmentSize: 1024})
		if err := s.Append(1, 0, [][]byte{[]byte("old0"), []byte("old1")}); err != nil {
			t.Fatalf("Append old stream 1: %v", err)
		}
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if err := s.Delete(1, 2, true, false, nil); err != nil {
			t.Fatalf("Delete drop: %v", err)
		}

		blockRemove.Store(true)
		otherDone := make(chan struct{})
		reuseDone := make(chan struct{})
		var reclaimErr, reuseErr error
		w := testworkers.Start(3, func(i int) error {
			switch i {
			case 0:
				reclaimErr = s.Reclaim(2, 1<<62)
				return nil
			case 1:
				<-entered
				if err := s.Append(2, 0, [][]byte{[]byte("other")}); err != nil {
					return fmt.Errorf("Append stream 2: %w", err)
				}
				close(otherDone)
				return nil
			default:
				<-otherDone
				reuseErr = s.Append(1, 0, [][]byte{[]byte("new0"), []byte("new1")})
				close(reuseDone)
				return nil
			}
		})
		<-entered
		synctest.Wait()
		select {
		case <-otherDone:
		default:
			relOnce()
			_ = w.Wait()
			t.Fatal("Append to unrelated stream blocked on dropped-stream RemoveAll")
		}
		select {
		case <-reuseDone:
			relOnce()
			_ = w.Wait()
			t.Fatal("Append reusing dropped stream ID returned before RemoveAll finished")
		default:
		}
		relOnce()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if reclaimErr != nil || reuseErr != nil {
			t.Fatalf("Reclaim=%v Append(1)=%v, want nil", reclaimErr, reuseErr)
		}
		dir := filepath.Join("streams", formatNumber(1))
		info, err := mem.Stat(dir)
		if err != nil || !info.IsDir() {
			t.Fatalf("new stream 1 directory %s missing: info=%v err=%v", dir, info, err)
		}
		if got := scanAll(t, s, 1); !slices.Equal(got, []string{"new0", "new1"}) {
			t.Fatalf("new stream 1 events = %q, want [new0 new1]", got)
		}
		root, ok := s.Root(1)
		if !ok || root.End != 2 {
			t.Fatalf("new stream 1 root = (%+v, %t), want end 2", root, ok)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		roots := map[logentry.StreamID]StreamRoot{1: root, 2: {End: 1}}
		if err := Cut(mem, "streams", roots, 2); err != nil {
			t.Fatalf("Cut: %v", err)
		}
		again, err := Open(mem, "streams", roots, Options{SegmentSize: 1024})
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		if got := scanAll(t, again, 1); !slices.Equal(got, []string{"new0", "new1"}) {
			t.Fatalf("reopened stream 1 events = %q, want [new0 new1]", got)
		}
		if err := again.Close(); err != nil {
			t.Fatalf("again.Close: %v", err)
		}
	})
}

func TestSyncDoesNotWaitForCompactionCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var blockCopy atomic.Bool
		entered := make(chan struct{})
		release := make(chan struct{})
		enterOnce := sync.OnceFunc(func() { close(entered) })
		relOnce := sync.OnceFunc(func() { close(release) })
		defer relOnce()

		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnOpen: func(base vfs.FS, name string) (vfs.File, error) {
				f, err := base.Open(name)
				if err != nil || !strings.HasSuffix(name, segmentName(0, 0)) {
					return f, err
				}
				return &vfstest.HookFile{
					Base: f,
					OnReadAt: func(base vfs.File, p []byte, off int64) (int, error) {
						if blockCopy.CompareAndSwap(true, false) {
							enterOnce()
							<-release
						}
						return base.ReadAt(p, off)
					},
				}, nil
			},
		}
		s := mustOpenMem(t, fsys, Options{SegmentSize: 32 + 10*18})
		var evs [][]byte
		for i := range 12 {
			evs = append(evs, fmt.Appendf(nil, "%02d", i))
		}
		if err := s.Append(1, 0, evs); err != nil {
			t.Fatalf("Append stream 1: %v", err)
		}
		if err := s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 7}}); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if err := s.Append(2, 0, [][]byte{[]byte("f0")}); err != nil {
			t.Fatalf("Append stream 2: %v", err)
		}

		blockCopy.Store(true)
		syncDone := make(chan struct{})
		var reclaimErr, syncErr error
		w := testworkers.Start(2, func(i int) error {
			if i == 0 {
				reclaimErr = s.Reclaim(4, 1<<62)
				return nil
			}
			<-entered
			syncErr = s.Sync()
			close(syncDone)
			return nil
		})
		<-entered
		synctest.Wait()
		select {
		case <-syncDone:
		default:
			relOnce()
			_ = w.Wait()
			t.Fatal("Sync waited for compaction copy")
		}
		if syncErr != nil {
			relOnce()
			_ = w.Wait()
			t.Fatalf("Sync during compaction copy: %v", syncErr)
		}
		if s.streams[2].segments[0].dirty {
			relOnce()
			_ = w.Wait()
			t.Fatal("stream 2 remained dirty after Sync completed")
		}
		relOnce()
		if err := w.Wait(); err != nil {
			t.Fatal(err)
		}
		if reclaimErr != nil {
			t.Fatalf("Reclaim: %v", reclaimErr)
		}
		if s.streams[1].segments[0].file.gen != 1 {
			t.Fatalf("compaction did not advance gen to 1")
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

func TestMissingDirAfterConcurrentMoveIsSkipped(t *testing.T) {
	t.Run("remove_retired_segment", func(t *testing.T) {
		var s *Store
		moved := false
		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnRemove: func(base vfs.FS, name string) error {
				if !moved && strings.HasSuffix(name, segmentName(0, 0)) {
					moved = true
					s.mu.Lock()
					s.streams[1].dir += ".00000000000000000005"
					s.mu.Unlock()
					return &fs.PathError{Op: "remove", Path: name, Err: fs.ErrNotExist}
				}
				return base.Remove(name)
			},
		}
		s = mustOpenMem(t, fsys, Options{SegmentSize: 32 + 2*18})
		if err := s.Append(1, 0, [][]byte{[]byte("a0"), []byte("a1"), []byte("a2")}); err != nil {
			t.Fatalf("Append: %v", err)
		}
		if err := s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 2}}); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if err := s.Reclaim(4, 1<<62); err != nil {
			t.Fatalf("Reclaim with moved dir = %v, want nil", err)
		}
		if !moved {
			t.Fatal("OnRemove hook did not fire")
		}
		if len(s.streams[1].segments) != 2 {
			t.Fatalf("segments = %d, want 2 (skipped segment kept)", len(s.streams[1].segments))
		}
		if s.nextReclaim > 4 {
			t.Fatalf("nextReclaim = %d, want <= 4", s.nextReclaim)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})

	t.Run("remove_unmoved_missing_file_still_breaks", func(t *testing.T) {
		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnRemove: func(_ vfs.FS, name string) error {
				return &fs.PathError{Op: "remove", Path: name, Err: fs.ErrNotExist}
			},
		}
		s := mustOpenMem(t, fsys, Options{SegmentSize: 32 + 2*18})
		if err := s.Append(1, 0, [][]byte{[]byte("a0"), []byte("a1"), []byte("a2")}); err != nil {
			t.Fatalf("Append: %v", err)
		}
		if err := s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 2}}); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if err := s.Reclaim(4, 1<<62); !errors.Is(err, diskerr.ErrWriteFailed) {
			t.Fatalf("Reclaim with unmoved missing file = %v, want ErrWriteFailed", err)
		}
	})

	t.Run("open_compaction_and_install", func(t *testing.T) {
		var s *Store
		mode := "create"
		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnCreate: func(base vfs.FS, name string) (vfs.File, error) {
				if mode == "create" && strings.HasSuffix(name, tmpSuffix) {
					s.mu.Lock()
					s.streams[1].dir += ".moved"
					s.mu.Unlock()
					return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
				}
				return base.Create(name)
			},
			OnRename: func(base vfs.FS, oldname, newname string) error {
				if mode == "rename" && strings.HasSuffix(oldname, tmpSuffix) {
					s.mu.Lock()
					s.streams[1].dir += ".moved"
					s.mu.Unlock()
					return &os.LinkError{Op: "rename", Old: oldname, New: newname, Err: fs.ErrNotExist}
				}
				return base.Rename(oldname, newname)
			},
		}
		s = mustOpenMem(t, fsys, Options{SegmentSize: 32 + 10*18})
		var evs [][]byte
		for i := range 12 {
			evs = append(evs, fmt.Appendf(nil, "%02d", i))
		}
		if err := s.Append(1, 0, evs); err != nil {
			t.Fatalf("Append: %v", err)
		}
		if err := s.Delete(1, 4, false, false, []logentry.StreamPosRange{{Start: 0, End: 7}}); err != nil {
			t.Fatalf("Delete: %v", err)
		}
		if err := s.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if err := s.Reclaim(4, 1<<62); err != nil {
			t.Fatalf("Reclaim create moved = %v, want nil", err)
		}
		mode = "rename"
		st := s.streams[1]
		seg := st.segments[0]
		origDir := filepath.Join("streams", formatNumber(1))
		st.dir = origDir
		s.mayReclaim(4)
		if err := s.Reclaim(4, 1<<62); err != nil {
			t.Fatalf("Reclaim rename moved = %v, want nil", err)
		}
		if seg.file.gen != 0 {
			t.Fatalf("seg.file.gen = %d, want 0 after skipped install", seg.file.gen)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}
