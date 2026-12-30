//go:build osmiatest

package node

import (
	"context"
	"errors"
	"fmt"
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
	"github.com/osmiadb/osmia/internal/format/backupfmt"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/queryprocessor"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

const basePeriod = 157 * time.Hour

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
	shards, err := shardmap.Marshal(shardmap.Map{Epoch: 1, Ranges: []shardmap.BucketRange{
		{Start: 0, End: keyspace.BucketCount, ShardID: shardmap.DataShardID(1)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return &backupDisk{rec: vfs.NewRecording(disk), clk: clock.NewVirtual(clock.Real{}), shards: shards}
}

func (d *backupDisk) run(t *testing.T, inject vfs.Injector, work func(p *queryprocessor.Processor, ex *background.Executor)) {
	t.Helper()
	store, err := objstore.Open(t.Context(), "file:///backup", objstore.Options{FS: vfs.NewFault(d.rec, inject)})
	if err != nil {
		t.Fatal(err)
	}
	d.runNode(t, d.rec, "/data", &backup.Options{Store: store, URL: "file:///backup", Retention: time.Hour}, work)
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
		t.Fatalf("node stopped with codes %v", *codes)
	}
}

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

func (d *backupDisk) idle(t *testing.T) {
	t.Helper()
	d.run(t, noFault, func(_ *queryprocessor.Processor, ex *background.Executor) {
		backgroundtest.RunFor(t, ex, d.clk, 5*time.Second)
	})
}

func (d *backupDisk) idleUntilRetentionDeletes(t *testing.T) {
	t.Helper()
	before := len(d.rec.Ops())
	d.run(t, noFault, func(_ *queryprocessor.Processor, ex *background.Executor) {
		backgroundtest.RunFor(t, ex, d.clk, 5*time.Second)
		for range 16 {
			if backupObjectRemoved(d.rec, before) {
				return
			}
			d.advance(t, time.Hour)
			backgroundtest.RunFor(t, ex, d.clk, 10*time.Second)
		}
		if !backupObjectRemoved(d.rec, before) {
			t.Fatal("retention deleted no backup object after advancing the last process")
		}
	})
}

func backupObjectRemoved(rec *vfs.Recording, since int) bool {
	for _, op := range rec.Ops()[since:] {
		if op.Kind == vfs.OpRemove && strings.HasPrefix(op.Path, "/backup/h/") {
			return true
		}
	}
	return false
}

func (d *backupDisk) advance(t *testing.T, by time.Duration) {
	t.Helper()
	if _, err := d.clk.Advance(by); err != nil {
		t.Fatal(err)
	}
}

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
		t.Errorf("restore after power loss: %v", err)
		return
	}
	if err := checkPublishedBases(t, store, res.Shards); err != nil {
		t.Errorf("published base after power loss: %v", err)
	}
	d.runNode(t, disk, "/restored", nil, func(p *queryprocessor.Processor, _ *background.Executor) {
		got, err := queryInts(t.Context(), p, tenant.Key{}, "SELECT id FROM t")
		if err != nil {
			t.Fatal(err)
		}
		if int64(len(got)) != d.rows {
			t.Errorf("restore after power loss has rows %v, want %d rows", got, d.rows)
		}
	})
}

func (d *backupDisk) lastBase(t *testing.T, shard ids.ShardID) string {
	t.Helper()
	dests, err := d.rec.List("/backup/h")
	if err != nil || len(dests) == 0 {
		return ""
	}
	slices.Sort(dests)
	destDir := "/backup/h/" + dests[len(dests)-1]
	hists, err := d.rec.List(destDir)
	if err != nil || len(hists) == 0 {
		return ""
	}
	slices.Sort(hists)
	dir := destDir + "/" + hists[len(hists)-1] + "/main/c"
	names, err := d.rec.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(names)
	for _, name := range slices.Backward(names) {
		data, err := vfs.ReadFile(d.rec, dir+"/"+name)
		if err != nil {
			t.Fatal(err)
		}
		_, payload, err := backupfmt.DecodeEnvelope(data)
		if err != nil {
			t.Fatal(err)
		}
		c, _, err := backupfmt.DecodeCommit(payload)
		if err != nil {
			t.Fatal(err)
		}
		nb, ok := c.Bases.(backupfmt.NewBases)
		if !ok {
			continue
		}
		for _, b := range nb.State.Bases {
			if b.ShardID == shard {
				return b.Manifest.String()
			}
		}
	}
	return ""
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

func TestBackupHoldsAfterAStopBeforeASyncAndALossOfPower(t *testing.T) {
	before := map[string]func(t *testing.T, d *backupDisk){
		"first bases": func(t *testing.T, d *backupDisk) {
			// Give the database its Meta identity before injecting destination
			// I/O errors so the test covers power loss during the first upload
			// of an existing database rather than an uninitialized claim.
			d.runNode(t, d.rec, "/data", nil, func(*queryprocessor.Processor, *background.Executor) {})
		},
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
								t.Logf("node stops before sync of %s", name)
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
					d.idleUntilRetentionDeletes(t)
					d.checkRestoreAfterPowerLoss(t)
				})
			})
		}
	}
}

func TestBackupPublishesNoBaseWhileItsObjectsCannotBeSynced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := newBackupDisk(t)
		var synced atomic.Bool
		d.commit(t, noFault)
		d.advance(t, basePeriod)
		d.run(t, func(class vfs.Class, name string) error {
			if class == vfs.ClassSync && strings.Contains(name, "/f/") && !synced.Load() {
				return syscall.EIO
			}
			return nil
		}, func(_ *queryprocessor.Processor, ex *background.Executor) {
			published := func() string { return d.lastBase(t, shardmap.GlobalID) }
			before := published()
			tryBases := func() {
				for range 30 {
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
					<-ctx.Done()
					cancel()
					backgroundtest.RunFor(t, ex, d.clk, 10*time.Second)
				}
			}
			tryBases()
			if now := published(); now != before {
				t.Errorf("node published base %s of global shard while object sync failed", now)
			}
			synced.Store(true)
			tryBases()
			if published() == before {
				t.Error("node published no base of global shard after sync succeeded")
			}
		})
	})
}
