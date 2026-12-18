//go:build osmiatest

package statemachine

import (
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/storagefixed"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

// fillRanges returns the range deletions of the rows of a table with no
// projection that fill a memtable: as many as a memtable holds at most.
func fillRanges() []logentry.Mutation {
	start := tablekey.TableRowGroupSpan(77).Start
	var muts []logentry.Mutation
	for i := range storagefixed.MemtableRangeDeletionsMax {
		lower := append(append([]byte{}, start...), byte(i>>8), byte(i))
		muts = append(muts, logentry.TableDeleteRange{Lower: lower, Upper: append(append([]byte{}, lower...), 0)})
	}
	return muts
}

// TestAViewDoesNotWaitWhileAWriteWaitsForRoom fills the memtables of the
// Table / State layer while its flush waits at the disk, and applies an
// entry that retires a .cpart file: the write waits for room with no lock
// that a View takes, so a View of the state before the entry opens at once.
// After the flush, the write goes in, and the retired file stays on the
// disk until the flush of its batch.
func TestAViewDoesNotWaitWhileAWriteWaitsForRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var armed atomic.Bool
		entered, release := make(chan struct{}), make(chan struct{})
		disk := vfs.NewMem()
		fsys := vfs.NewFault(disk, func(class vfs.Class, name string) error {
			if class == vfs.ClassWrite && strings.HasPrefix(name, path.Join("state", tablesDir)+"/") && armed.CompareAndSwap(true, false) {
				close(entered)
				<-release
			}
			return nil
		})
		it := openItMachine(t, fsys)
		for i := range uint64(8) {
			it.apply(itInsert(t, string(rune('a'+i)), i+1, int64(i))...)
		}
		it.seal(8)
		old := it.m.ColumnarParts()[0].Hash

		it.apply(fillRanges()...)
		armed.Store(true)
		// The write freezes the full memtable, and its flush waits at the
		// disk.
		it.apply(itInsert(t, "z", 9, 9)...)
		<-entered
		it.apply(fillRanges()...)
		before := it.m.AppliedLSN()
		it.at = it.at.Add(time.Second)
		rows := tablekey.TableRowGroupSpan(itTable)
		data, err := logentry.EncodeEntry(logentry.Entry{LeaderTime: it.at, Mutations: []logentry.Mutation{logentry.TableDeleteRange{Lower: rows.Start, Upper: rows.End}}})
		if err != nil {
			t.Fatal(err)
		}
		workers := testworkers.Start(1, func(int) error { return it.m.Apply(before+1, data) })
		synctest.Wait()

		views := it.m.views
		if !views.storeMu.TryRLock() {
			t.Error("the write that waits for room holds the store lock of the Views")
		} else {
			views.storeMu.RUnlock()
			v, err := it.m.Views().View()
			if err != nil {
				t.Fatal(err)
			}
			if v.LSN() != before {
				t.Errorf("the View while the write waits reads LSN %d, want %d", v.LSN(), before)
			}
			if err := v.Close(); err != nil {
				t.Fatal(err)
			}
		}
		close(release)
		if err := workers.Wait(); err != nil {
			t.Fatal(err)
		}
		if len(it.m.ColumnarParts()) != 0 {
			t.Fatal("the entry that deleted the rows of the table kept its files")
		}
		if !onDisk(t, disk, cpartPath(old)) {
			t.Error("the retired file left the disk before a flush made its batch durable")
		}
		if err := it.m.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if onDisk(t, disk, cpartPath(old)) {
			t.Error("the retired file stays on the disk after the flush of its batch")
		}
		if err := it.m.Close(); err != nil {
			t.Fatal(err)
		}
	})
}
