package node

import (
	"bytes"
	"fmt"
	"io"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
)

// walHolds reports whether a file under dir holds needle.
func walHolds(t *testing.T, fsys vfs.FS, dir string, needle []byte) bool {
	t.Helper()
	names, err := fsys.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		f, err := fsys.Open(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(f)
		if cerr := f.Close(); err != nil || cerr != nil {
			t.Fatalf("read %s: %v, close: %v", name, err, cerr)
		}
		if bytes.Contains(data, needle) {
			return true
		}
	}
	return false
}

// TestTheBytesOfADeletedRowLeaveTheCommitLogWithinAnHour deletes a row right
// after a checkpoint. The flush of each checkpoint takes time on the clock of
// the node, and another write commits at its end, which has to wait for the
// next checkpoint in the segment that holds the row. So the row waits for two
// checkpointTime and two flushes, the longest time there is.
func TestTheBytesOfADeletedRowLeaveTheCommitLogWithinAnHour(t *testing.T) {
	// A disk that is not faulty holds an I/O for up to 60 s.
	for _, flushTime := range []time.Duration{time.Second, 20 * time.Second, time.Minute} {
		t.Run(flushTime.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				vc := clock.NewVirtual(clock.Real{})
				vc.Freeze()
				fsys := newSlowSyncFS(filepath.ToSlash(filepath.Join(ShardDir("data", shardmap.GlobalID), "kv")))
				h, _, codes := testHalter()
				// The time starts each checkpoint, not the amount.
				n, err := Open(withExecutor(t, Options{
					FS: fsys, Dir: "data", Clock: vc, Stop: h.Stop,
					CheckpointAmount: 64 << 20, SegmentSize: 64 << 20,
				}))
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					fsys.onSync.Store(nil)
					if err := n.Close(t.Context(), true); err != nil {
						t.Error(err)
					}
					if len(*codes) != 0 {
						t.Errorf("the node stopped: %v", *codes)
					}
				}()
				advance := func(d time.Duration) {
					if _, err := vc.Advance(d); err != nil {
						t.Error(err)
					}
				}
				writes := 0
				write := func(muts ...logentry.Mutation) {
					writes++
					stamp := ids.StampOf(vc.WallNow().Time())
					if last, ok := n.global.machine.LeaderTime().Get(); ok && stamp <= last {
						stamp = last.Next()
					}
					data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: stamp, Mutations: muts})
					if err != nil {
						t.Fatal(err)
					}
					applyEach(t, n, [][]byte{data})
					// Wait for Apply (including AfterApply arming dueAt) to finish;
					// avoid synctest.Wait because the checkpoint stage may invoke
					// this callback from a non-root goroutine.
					<-n.global.run.waitPassed(n.global.machine.AppliedLSN())
				}
				other := func() {
					write(logentry.TablePut{Key: fmt.Appendf(nil, "other%06d", writes), Value: []byte("v")})
				}
				inFlush := false
				flush := func() {
					if inFlush {
						return
					}
					inFlush = true
					advance(flushTime)
					other()
				}
				quiet := func() {
					n.o.Executor.RunUntilQuiet()
					inFlush = false
				}
				quiet()
				other()
				fsys.onSync.Store(&flush)
				if err := n.checkpointer.Checkpoint(); err != nil {
					t.Fatal(err)
				}
				inFlush = false

				row := []byte("THE-BYTES-OF-THE-DELETED-ROW")
				write(logentry.TablePut{Key: []byte("row"), Value: row})
				write(logentry.TableDelete{Key: []byte("row")})
				deleted := vc.WallNow().Time()
				walDir := filepath.Join("data", WALDir)
				if !walHolds(t, fsys, walDir, row) {
					t.Fatal("the CommitLog does not hold the row after its delete")
				}
				age := func() time.Duration { return vc.WallNow().Time().Sub(deleted) }
				for age() <= time.Hour && walHolds(t, fsys, walDir, row) {
					advance(10 * time.Second)
					quiet()
				}
				if age() > time.Hour {
					t.Errorf("the CommitLog still held the bytes of the row %s after its delete, want at most 1h", age())
				}
			})
		})
	}
}
