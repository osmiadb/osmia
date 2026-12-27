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
	// The fixture may leave tables of the files, which would make each call
	// below a hit.
	e.tables.forget(df.Name)
	e.tables.forget(vf.Name)
	if len(e.tables.m) != 0 || len(e.tables.v) != 0 {
		t.Fatalf("tables hold %d data and %d value entries before the misses, want none", len(e.tables.m), len(e.tables.v))
	}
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

// missTwice calls open, and calls it again between the miss of the first call
// under RLock and its write lock, so that both calls miss. It returns the
// result of each call.
func missTwice[R any](t *testing.T, ts *tables, open func() (R, error)) (first, second R) {
	t.Helper()
	misses := 0
	var secondErr error
	ts.onMiss = func() {
		misses++
		if misses == 1 {
			second, secondErr = open()
		}
	}
	first, err := open()
	ts.onMiss = nil
	if err != nil || secondErr != nil {
		t.Fatalf("the two calls return %v and %v", err, secondErr)
	}
	if misses != 2 {
		t.Fatalf("%d calls miss under RLock, want 2", misses)
	}
	return first, second
}

func TestTablesCallsThatBothMissShareOneReader(t *testing.T) {
	e, df, vf := openTablesFixture(t)
	// The tables of the test are empty, and only the test reads them.
	ts := newTables(e.tables.fs, e.tables.files, e.tables.blocks, e.tables.storeID, nil)
	t.Run("data file", func(t *testing.T) {
		first, second := missTwice(t, &ts, func() (*datafile.Reader, error) { return ts.reader(df) })
		if first != second {
			t.Fatalf("two calls that miss get the readers %p and %p, want one", first, second)
		}
	})
	t.Run("value file", func(t *testing.T) {
		first, second := missTwice(t, &ts, func() (*valuefile.Reader, error) { return ts.valueReader(vf) })
		if first != second {
			t.Fatalf("two calls that miss get the readers %p and %p, want one", first, second)
		}
	})
}
