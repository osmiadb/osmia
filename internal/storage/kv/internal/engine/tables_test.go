package engine

import (
	"testing"

	"github.com/osmiadb/osmia/internal/environment/vfs"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/datafile"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/manifest"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/memtable"
	"github.com/osmiadb/osmia/internal/storage/kv/internal/valuefile"
	"github.com/osmiadb/osmia/internal/testkit/testworkers"
)

func openTablesFixture(t *testing.T) (*Engine, manifest.DataFile, manifest.ValueFile) {
	t.Helper()
	f := valueFixed()
	f.ValueFileSizeTarget = 64
	e := mustOpen(t, options(vfs.NewMem(), f, nil))
	var ops []memtable.Op
	ops = append(ops, sets(keysOf("a", 4), 'v', 8)...)
	ops = append(ops, set("small", "val"))
	mustWrite(t, e, "r", ops...)
	mustFlush(t, e)

	var df manifest.DataFile
	foundData := false
	for _, r := range e.current().Runs(0) {
		if files := r.Files(); len(files) > 0 {
			df = files[0]
			foundData = true
			break
		}
	}
	if !foundData {
		t.Fatal("flush produced no data file")
	}
	vfsList := valueFilesOf(e)
	if len(vfsList) == 0 {
		t.Fatal("flush produced no value file")
	}
	return e, df, vfsList[0]
}

func TestTablesHitUnderRLockDoesNotDeadlock(t *testing.T) {
	e, df, vf := openTablesFixture(t)
	wantData, err := e.tables.reader(df)
	if err != nil {
		t.Fatal(err)
	}
	wantVal, err := e.tables.valueReader(vf)
	if err != nil {
		t.Fatal(err)
	}

	e.tables.mu.RLock()
	defer e.tables.mu.RUnlock()
	gotData, err := e.tables.reader(df)
	if err != nil || gotData != wantData {
		t.Fatalf("reader under RLock = (%p, %v), want (%p, nil)", gotData, err, wantData)
	}
	gotVal, err := e.tables.valueReader(vf)
	if err != nil || gotVal != wantVal {
		t.Fatalf("valueReader under RLock = (%p, %v), want (%p, nil)", gotVal, err, wantVal)
	}
}

func TestTablesMissCoalescesOpenAndForgetDropsEntries(t *testing.T) {
	const workers = 8
	e, df, vf := openTablesFixture(t)
	dataReaders := make([]*datafile.Reader, workers)
	valReaders := make([]*valuefile.Reader, workers)
	err := testworkers.Start(workers, func(i int) error {
		var err error
		dataReaders[i], err = e.tables.reader(df)
		if err != nil {
			return err
		}
		valReaders[i], err = e.tables.valueReader(vf)
		return err
	}).Wait()
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i < workers; i++ {
		if dataReaders[i] != dataReaders[0] {
			t.Fatalf("worker %d got data reader %p, want %p", i, dataReaders[i], dataReaders[0])
		}
		if valReaders[i] != valReaders[0] {
			t.Fatalf("worker %d got value reader %p, want %p", i, valReaders[i], valReaders[0])
		}
	}

	e.tables.forget(df.Name)
	e.tables.forget(vf.Name)
	if len(e.tables.m) != 0 || len(e.tables.v) != 0 {
		t.Fatalf("tables retained %d data and %d value entries after forget", len(e.tables.m), len(e.tables.v))
	}
	afterData, err := e.tables.reader(df)
	if err != nil {
		t.Fatal(err)
	}
	afterVal, err := e.tables.valueReader(vf)
	if err != nil {
		t.Fatal(err)
	}
	if afterData == dataReaders[0] || afterVal == valReaders[0] {
		t.Fatal("reader after forget returned forgotten instance")
	}
}
