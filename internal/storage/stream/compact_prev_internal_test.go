package stream

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
	"github.com/osmiadb/osmia/internal/testkit/vfstest"
)

// TestReadDuringRemovalOfTheFileBeforeACompaction reads, at an LSN before the
// compaction, while Reclaim removes the file before it. Reclaim was told that
// this LSN is free, so the read must not open the removed file.
func TestReadDuringRemovalOfTheFileBeforeACompaction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		removed := make(chan struct{})
		release := make(chan struct{})
		fsys := &vfstest.HookFS{
			Base: vfs.NewMem(),
			OnRemove: func(base vfs.FS, name string) error {
				err := base.Remove(name)
				if strings.HasSuffix(name, segmentName(0, 0)) {
					close(removed)
					<-release
				}
				return err
			},
		}
		s := mustOpenMem(t, fsys, Options{SegmentSize: segmentHeaderSize + 4*18})
		if err := errors.Join(
			s.Append(1, 0, [][]byte{[]byte("e0"), []byte("e1"), []byte("e2"), []byte("e3"), []byte("e4")}),
			s.Delete(1, 1, false, false, []logentry.StreamPosRange{{Start: 0, End: 3}}),
			s.Sync(),
		); err != nil {
			t.Fatal(err)
		}
		reclaim := testworkers.Start(1, func(int) error { return s.Reclaim(1, 1<<62) })
		<-removed
		read := make(chan struct{})
		var readErr error
		reader := testworkers.Start(1, func(int) error {
			_, readErr = s.ReadPosition(1, 0, 0)
			close(read)
			return nil
		})
		synctest.Wait()
		// A read that opens the removed file breaks the Store, and then waits
		// for the removal to end.
		returned := false
		select {
		case <-read:
			returned = true
		default:
		}
		close(release)
		if err := errors.Join(reader.Wait(), reclaim.Wait()); err != nil {
			t.Fatal(err)
		}
		if !returned || !errors.Is(readErr, ErrNotFound) {
			t.Fatalf("ReadPosition during the removal = %v, returned %t, want ErrNotFound at once", readErr, returned)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
