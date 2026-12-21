//go:build osmiatest

package txn

import (
	"testing"

	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/format/keyspace/tablekey"
	"github.com/osmiadb/osmia/internal/testkit/testport"
)

// Under the defect that keeps the reads of the first table of a statement
// only, a reverse bitmap read of the first table stays, and one of a later
// table goes.
func TestTheDefectOfTheFirstTableDropsALaterReverseBitmapRead(t *testing.T) {
	testport.SetDefect(defectFirstTableOnly, true)
	t.Cleanup(func() { testport.SetDefect(defectFirstTableOnly, false) })
	tx := New(newSnapshot(1), &counter{}, request(t))
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	row, err := tablekey.TableRowKey(7, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.RecordReadKey(nil, row); err != nil {
		t.Fatal(err)
	}
	recordReverse(t, tx, nil, 2, rowsOf(1))
	if err := tx.RecordReadReverseBitmap(nil, 8, 2, keyspace.NoTenant(), rowsOf(1)); err != nil {
		t.Fatal(err)
	}
	got := tx.Reads()
	if len(got) != 2 || got[1].Object != 7 || got[1].rows == nil {
		t.Fatalf("the statement records %d reads, want the row and the reverse read of the table 7", len(got))
	}
	recount(t, "a reverse read that the defect dropped", tx)
}

func TestReadSetFirstTableSavepointRollback(t *testing.T) {
	testport.SetDefect(defectFirstTableOnly, true)
	t.Cleanup(func() { testport.SetDefect(defectFirstTableOnly, false) })
	tx := New(newSnapshot(1), &counter{}, request(t))
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	sp, err := tx.Savepoint()
	if err != nil {
		t.Fatal(err)
	}
	row7, err := tablekey.TableRowKey(7, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.RecordReadKey(nil, row7); err != nil {
		t.Fatal(err)
	}
	if !tx.occ.reads.first.IsSome() {
		t.Fatal("expected first table to be recorded")
	}
	sp.Rollback()
	if tx.occ.reads.first.IsSome() {
		t.Fatal("expected Savepoint.Rollback to clear first table")
	}
	row8, err := tablekey.TableRowKey(8, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.RecordReadKey(nil, row8); err != nil {
		t.Fatal(err)
	}
	if got := tx.Reads(); len(got) != 1 || got[0].Object != 8 {
		t.Fatalf("after rollback, reads = %+v, want single read of table 8", got)
	}
}

func TestReadSetFirstTableResetsOnNextStatementStep(t *testing.T) {
	testport.SetDefect(defectFirstTableOnly, true)
	t.Cleanup(func() { testport.SetDefect(defectFirstTableOnly, false) })
	tx := New(newSnapshot(1), &counter{}, request(t))
	if _, err := tx.BeginStatement(0); err != nil {
		t.Fatal(err)
	}
	row7, err := tablekey.TableRowKey(7, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.RecordReadKey(nil, row7); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.BeginStatement(1); err != nil {
		t.Fatal(err)
	}
	row8, err := tablekey.TableRowKey(8, keyspace.NoTenant(), []tablekey.Value{tablekey.Int64(1)})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.RecordReadKey(nil, row8); err != nil {
		t.Fatal(err)
	}
	if got := tx.Reads(); len(got) != 2 || got[0].Object != 7 || got[1].Object != 8 {
		t.Fatalf("after BeginStatement(1), reads = %+v, want reads of tables 7 and 8", got)
	}
}
