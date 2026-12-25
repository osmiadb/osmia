//go:build osmiatest

package node

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/osmiadb/osmia/internal/background"
	"github.com/osmiadb/osmia/internal/backup"
	"github.com/osmiadb/osmia/internal/backup/objstore"
	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// basePeriod is a time after which a new base of each shard is due.
const basePeriod = 157 * time.Hour

// backupDisk holds the data directory of a node and its file:// destination.
type backupDisk struct {
	rec    *vfs.Recording
	clk    *clock.Virtual
	shards []byte
	rows   int64
}

func newBackupDisk(t *testing.T) *backupDisk {
	t.Helper()
	disk := vfs.NewMem()
	if err := disk.Mkdir("/backup"); err != nil {
		t.Fatal(err)
	}
	// One Data Shard keeps the number of the syncs small, and of the runs.
	shards, err := shardmap.Marshal(shardmap.Map{Epoch: 1, Ranges: []shardmap.BucketRange{
		{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.DataShardID(1)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return &backupDisk{rec: vfs.NewRecording(disk), clk: clock.NewVirtual(clock.Real{}), shards: shards}
}

// run runs a node until its work ends. inject sees the accesses to the
// destination only.
func (d *backupDisk) run(t *testing.T, inject vfs.Injector, work func(p *queryprocessor.Processor, ex *background.Executor)) {
	t.Helper()
	store, err := objstore.Open(t.Context(), "file:///backup", objstore.Options{FS: vfs.NewFault(d.rec, inject)})
	if err != nil {
		t.Fatal(err)
	}
	d.runNode(t, d.rec, "/data", &backup.Options{Store: store, Retention: time.Hour}, work)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
}

func (d *backupDisk) runNode(t *testing.T, fsys vfs.FS, dir string, bo *backup.Options, work func(p *queryprocessor.Processor, ex *background.Executor)) {
	t.Helper()
	h, _, codes := testHalter()
	ex := backgroundtest.New(t, d.clk)
	n, err := Open(Options{
		FS: fsys, Dir: dir, Clock: d.clk, Stop: h.Stop, Executor: ex, SegmentSize: 1, Backup: bo, InitialShardMap: d.shards,
	})
	if err != nil {
		t.Fatal(err)
	}
	p, err := n.Lead(t.Context())
	if err != nil {
		t.Fatal(errors.Join(err, n.Close(context.Background(), false)))
	}
	work(p, ex)
	if err := n.Close(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	if len(*codes) != 0 {
		t.Fatalf("the node stopped with the codes %v", *codes)
	}
}

// commit runs a node that commits one more row and one more table, ships its
// WAL, publishes the bases that are due, and deletes what no restore needs.
func (d *backupDisk) commit(t *testing.T, inject vfs.Injector) {
	t.Helper()
	d.run(t, inject, func(p *queryprocessor.Processor, ex *background.Executor) {
		if d.rows == 0 {
			mustRun(t, p, tenant.Key{}, "CREATE TABLE t (id INT64, PRIMARY KEY (id))")
		}
		d.rows++
		mustRun(t, p, tenant.Key{},
			fmt.Sprintf("CREATE TABLE t%d (id INT64, PRIMARY KEY (id))", d.rows),
			fmt.Sprintf("INSERT INTO t (id) VALUES (%d)", d.rows))
		backgroundtest.RunFor(t, ex, d.clk, 5*time.Second)
	})
}

// idle runs a node as commit does, without a commit.
func (d *backupDisk) idle(t *testing.T) {
	t.Helper()
	d.run(t, noFault, func(_ *queryprocessor.Processor, ex *background.Executor) {
		backgroundtest.RunFor(t, ex, d.clk, 5*time.Second)
	})
}

func (d *backupDisk) advance(t *testing.T, by time.Duration) {
	t.Helper()
	if _, err := d.clk.Advance(by); err != nil {
		t.Fatal(err)
	}
}

// checkRestoreAfterPowerLoss loses the power of the disk, and checks that
// each published base is whole, and that a restore has every row.
func (d *backupDisk) checkRestoreAfterPowerLoss(t *testing.T) {
	t.Helper()
	disk, err := d.rec.Crash(len(d.rec.Ops()), vfs.LoseUnsynced)
	if err != nil {
		t.Fatal(err)
	}
	store, err := objstore.OpenReader(t.Context(), "file:///backup", objstore.Options{FS: disk})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	}()
	res, err := backup.Restore(t.Context(), backup.RestoreOptions{FS: disk, Store: store, DataDir: "/restored", Clock: d.clk})
	if err != nil {
		t.Errorf("restore after a loss of power: %v", err)
		return
	}
	if err := checkPublishedBases(t, store, res.Shards); err != nil {
		t.Errorf("a published base after a loss of power: %v", err)
	}
	d.runNode(t, disk, "/restored", nil, func(p *queryprocessor.Processor, _ *background.Executor) {
		got, err := queryInts(t.Context(), p, tenant.Key{}, "SELECT id FROM t")
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(got)) != d.rows {
			t.Errorf("a restore after a loss of power has the rows %v, want %d rows", got, d.rows)
		}
	})
}

func checkPublishedBases(t *testing.T, store objstore.Reader, shards []ids.ShardID) error {
	t.Helper()
	r, err := backup.OpenSnapshotReader(t.Context(), store)
	if err != nil {
		return err
	}
	var errs []error
	for _, shard := range shards {
		for _, m := range r.BaseManifests(shard) {
			for _, file := range m.Files {
				_, err := r.ReadBaseObject(t.Context(), shard, file)
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(append(errs, r.Close())...)
}

func noFault(vfs.Class, string) error { return nil }

// A node with a file:// destination stops right before the sync of a directory
// of the destination, and the next node goes on from the names that it sees.
// The power fails after that. The destination holds every committed row, and
// each base that it published is whole. The test does this for each such sync
// of three nodes: one that publishes the first bases, one that ships only WAL,
// and one that publishes new bases and deletes the old ones.
func TestBackupHoldsAfterAStopBeforeASyncAndALossOfPower(t *testing.T) {
	before := map[string]func(t *testing.T, d *backupDisk){
		"first bases": func(*testing.T, *backupDisk) {},
		"only WAL": func(t *testing.T, d *backupDisk) {
			d.commit(t, noFault)
		},
		"new bases": func(t *testing.T, d *backupDisk) {
			for range 2 {
				d.commit(t, noFault)
				d.advance(t, basePeriod)
			}
		},
	}
	for _, name := range slices.Sorted(maps.Keys(before)) {
		for at, stopped := 1, true; stopped; at++ {
			t.Run(fmt.Sprintf("%s/%d", name, at), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					d := newBackupDisk(t)
					before[name](t, d)
					n := 0
					stopped = false
					d.commit(t, func(class vfs.Class, name string) error {
						if class == vfs.ClassSync && !strings.HasPrefix(name, "/backup/.tmp") {
							n++
							if n == at {
								stopped = true
								t.Logf("the node stops before the sync of %s", name)
							}
						}
						if stopped && class != vfs.ClassRead {
							return syscall.EIO
						}
						return nil
					})
					d.idle(t)
					d.checkRestoreAfterPowerLoss(t)
					d.advance(t, basePeriod)
					d.idle(t)
					d.checkRestoreAfterPowerLoss(t)
				})
			})
		}
	}
}

// The directory of the objects of a shard cannot be synced, and the node goes
// on. The node publishes no base that counts on these objects until a sync of
// the directory succeeds.
func TestBackupPublishesNoBaseWhileItsObjectsCannotBeSynced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newBackupDisk(t)
		var synced atomic.Bool
		d.run(t, func(class vfs.Class, name string) error {
			if class == vfs.ClassSync && name == "/backup/shards/global/objects" && !synced.Load() {
				return syscall.EIO
			}
			return nil
		}, func(_ *queryprocessor.Processor, ex *background.Executor) {
			published := func() int {
				names, err := d.rec.List("/backup/shards/global/bases")
				if err != nil && !errors.Is(err, fs.ErrNotExist) {
					t.Fatal(err)
				}
				return len(names)
			}
			// The node abandons a base that makes no progress for two minutes of
			// the monotonic clock. The next base finds the objects of that one.
			tryBases := func() {
				for range 30 {
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					<-ctx.Done()
					cancel()
					backgroundtest.RunFor(t, ex, d.clk, 10*time.Second)
				}
			}
			tryBases()
			if n := published(); n != 0 {
				t.Errorf("the node published %d bases of the global shard while no sync of their objects succeeded", n)
			}
			synced.Store(true)
			tryBases()
			if n := published(); n != 1 {
				t.Errorf("the node published %d bases of the global shard after the sync succeeded, want 1", n)
			}
		})
	})
}
