//go:build osmiatest

package node

import (
	"errors"
	"fmt"
	"testing"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/logentry"
)

// TestAStartKeepsWhatAStoppedFirstStartMade stops the process at each
// boundary of the first start of a node, while the operating system runs on.
// The next start then finds directories whose names are not durable. It
// commits entries, makes a checkpoint, and stops with no error. A loss of
// power after that loses none of them.
func TestAStartKeepsWhatAStoppedFirstStartMade(t *testing.T) {
	open := func(t *testing.T, fsys vfs.FS) *Node {
		t.Helper()
		h, _, _ := testHalter()
		n, err := Open(withExecutor(t, Options{FS: fsys, Dir: "srv/data", Clock: clock.Real{}, Stop: h.Stop, SegmentSize: 1}))
		if err != nil {
			t.Fatalf("open the node: %v", err)
		}
		return n
	}
	first := vfs.NewRecording(vfs.NewMem())
	if err := open(t, first).Close(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	const entries = 5
	for b, op := range first.Ops() {
		if op.Kind != vfs.OpMkdir {
			continue
		}
		t.Run(fmt.Sprintf("stop after %v", op), func(t *testing.T) {
			rec, err := first.At(b + 1)
			if err != nil {
				t.Fatal(err)
			}
			n := open(t, rec)
			appendCommitted(t, n, 0, entries)
			if err := n.Close(t.Context(), true); err != nil {
				t.Fatal(err)
			}
			disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
			if err != nil {
				t.Fatal(err)
			}
			n = open(t, disk)
			if got := n.global.machine.AppliedLSN(); got != logentry.LSN(entries) {
				t.Errorf("after the loss of power, the state is at LSN %d, want %d", got, entries)
			}
			if got := n.global.log.CommittedLSN(); got != logentry.LSN(entries) {
				t.Errorf("after the loss of power, the last committed entry is at LSN %d, want %d", got, entries)
			}
			if err := n.Close(t.Context(), false); err != nil {
				t.Error(err)
			}
		})
	}
}

// TestAStartFailsWhenItCannotMakeTheDataDirectoryDurable fails the sync of
// the directory that holds the data directory, on a first start and on a
// start that finds the data directory.
func TestAStartFailsWhenItCannotMakeTheDataDirectoryDurable(t *testing.T) {
	errDisk := errors.New("the disk is broken")
	for _, found := range []bool{false, true} {
		t.Run(fmt.Sprintf("the data directory exists %t", found), func(t *testing.T) {
			mem := vfs.NewMem()
			if err := vfs.MkdirAll(mem, "/srv"); err != nil {
				t.Fatal(err)
			}
			if found {
				if err := mem.Mkdir("/srv/data"); err != nil {
					t.Fatal(err)
				}
			}
			disk := vfs.NewFault(mem, func(class vfs.Class, path string) error {
				if class == vfs.ClassSync && path == "/srv" {
					return errDisk
				}
				return nil
			})
			h, _, _ := testHalter()
			if _, err := Open(withExecutor(t, Options{FS: disk, Dir: "/srv/data", Clock: clock.Real{}, Stop: h.Stop})); !errors.Is(err, errDisk) {
				t.Fatalf("open the node = %v, want the error of the disk", err)
			}
		})
	}
}

// TestMakeShardDirsMakesFoundDirectoriesDurable stops the process after it
// made the shard directories and before it synced the directory that holds
// them. The next start finds all of them.
func TestMakeShardDirsMakesFoundDirectoriesDurable(t *testing.T) {
	start := vfs.NewMem()
	if err := vfs.MkdirAll(start, "/data/"+ShardsDir); err != nil {
		t.Fatal(err)
	}
	rec := vfs.NewRecording(start)
	shardIDs := AllShardIDs()
	for _, id := range shardIDs {
		if err := rec.Mkdir(ShardDir("/data", id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := makeShardDirs(rec, "/data", shardIDs); err != nil {
		t.Fatal(err)
	}
	disk, err := rec.Crash(len(rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range shardIDs {
		if _, err := disk.Stat(ShardDir("/data", id)); err != nil {
			t.Errorf("after the loss of power, the directory of shard %q: %v", id, err)
		}
	}
}
