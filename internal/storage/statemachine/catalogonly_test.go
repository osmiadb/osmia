package statemachine_test

import (
	"errors"
	"io/fs"
	"testing"
	"time"

	"github.com/osmiadb/osmia/internal/environment/clock"
	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/storage/kv"
	"github.com/osmiadb/osmia/internal/storage/statemachine"
	"github.com/osmiadb/osmia/internal/testkit/backgroundtest"
)

// openCatalog opens a Machine of Options.CatalogOnly in the directory dir on
// fsys, and closes it at the end of the test.
func openCatalog(t *testing.T, fsys vfs.FS, dir string) *statemachine.Machine {
	t.Helper()
	m, err := statemachine.Open(fsys, dir, statemachine.Options{
		Tables:      kv.Options{Clock: clock.Real{}, Executor: backgroundtest.New(t, clock.Real{})},
		CatalogOnly: true,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := m.Close(); err != nil && !errors.Is(err, kv.ErrClosed) {
			t.Errorf("Close: %v", err)
		}
	})
	return m
}

// TestACatalogMachineHasTheTablesAlone opens a Machine of the catalog: it
// makes no directory of the Stream layer or of the Columnar Store, Layers
// gives no Stream layer, an entry that changes a stream does not follow its
// state, and a snapshot of it holds the files of the tables alone and
// installs into another Machine of the catalog.
func TestACatalogMachineHasTheTablesAlone(t *testing.T) {
	fsys := vfs.NewMem()
	m := openCatalog(t, fsys, "meta")
	for _, dir := range []string{"meta/streams", "meta/columnar"} {
		if _, err := fsys.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Stat(%s) = %v, want no directory", dir, err)
		}
	}
	if tables, streams := m.Layers(); tables == nil || streams != nil {
		t.Fatalf("Layers() = (%v, %v), want the Table / State layer alone", tables, streams)
	}
	applyAll(t, m, entry{at: t0, mutations: []logentry.Mutation{put("a", "1"), put("b", "2")}}, entry{at: t0.Add(time.Second), mutations: []logentry.Mutation{del("a")}})
	for _, mut := range []logentry.Mutation{emit(1, 0, "e0"), deleteEvents(1, 0, 1)} {
		data := mustEncode(t, logentry.Entry{LeaderTime: ids.StampOf(t0.Add(time.Second)), Mutations: []logentry.Mutation{put("c", "3"), mut}})
		if err := m.Apply(3, data); err == nil {
			t.Fatalf("Apply of an entry with %T = nil, want an error", mut)
		}
	}
	if _, err := m.Digest(); err != nil {
		t.Fatalf("Digest: %v", err)
	}
	snap, err := m.TakeSnapshot()
	if err != nil {
		t.Fatalf("TakeSnapshot: %v", err)
	}
	defer func() {
		if err := snap.Close(); err != nil {
			t.Errorf("close the snapshot: %v", err)
		}
	}()
	for _, f := range snap.Files() {
		if len(f.Path) < 3 || f.Path[:3] != "kv/" {
			t.Fatalf("the snapshot has the file %s, want the files of the tables alone", f.Path)
		}
	}
	dst := openCatalog(t, fsys, "copy")
	if err := dst.InstallSnapshot(snap); err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if dst.AppliedLSN() != 2 || digest(t, dst) != digest(t, m) {
		t.Fatalf("the copy is at LSN %d with another digest, want LSN 2 and the digest of the source", dst.AppliedLSN())
	}
	for _, dir := range []string{"copy/streams", "copy/columnar"} {
		if _, err := fsys.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Stat(%s) = %v after the install, want no directory", dir, err)
		}
	}
}
