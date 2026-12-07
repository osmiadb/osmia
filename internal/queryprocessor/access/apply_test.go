package access

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// writeCounter is a Txn with no row. It counts the puts and the deletes.
type writeCounter struct{ puts, deletes int }

func (w *writeCounter) Get(txn.Source, []byte) ([]byte, bool, error) { return nil, false, nil }
func (w *writeCounter) Scan(_ txn.Source, _, _ []byte, _ func(key, value []byte) error) error {
	return nil
}
func (w *writeCounter) Put(_, _ []byte)                { w.puts++ }
func (w *writeCounter) Delete([]byte)                  { w.deletes++ }
func (w *writeCounter) PutRow(_, _ []byte, _ txn.Rows) { w.puts++ }
func (w *writeCounter) DeleteRow(_ []byte, _ txn.Rows) { w.deletes++ }
func (w *writeCounter) DeleteRange(_, _ []byte)        {}
func (w *writeCounter) Wrote([]byte) bool              { return false }
func (w *writeCounter) CatalogBytes() (int64, error)   { return 0, nil }

func (w *writeCounter) Append(*catalog.Table, []txn.Appended) error { return nil }
func (w *writeCounter) ScanColumnar(*catalog.Table, txn.ColumnarScan, func(txn.ColumnarBatch) error) error {
	return nil
}
func (w *writeCounter) TruncateColumnar(*catalog.Table, tenant.ID) error { return nil }
func (w *writeCounter) PurgeColumnar(tenant.ID) error                    { return nil }
func (w *writeCounter) Lookup(key []byte) ([]byte, bool, error)          { return w.Get(nil, key) }
func (w *writeCounter) Require(_ txn.Precondition)                       {}
func (w *writeCounter) Truncated(*catalog.Table, tenant.ID)              {}
func (w *writeCounter) HasTruncated(catalog.ObjectID, tenant.ID) bool    { return false }

// The loops of Apply pass each write through the account of the statement.
// When the transaction ended, Apply stops at the first check, after 1024
// writes of small rows, and returns the error of the end.
func TestApplyStopsAtTheEndOfItsTransaction(t *testing.T) {
	tbl := accounts(t, 9)
	rows := make([]Row, 3000)
	for i := range rows {
		row, err := Encode(tbl, []types.Value{types.Int64Value(int64(i)), types.StringValue("o"), types.Int64Value(0), types.BoolValue(true), types.Null()})
		if err != nil {
			t.Fatal(err)
		}
		rows[i] = row
	}
	for _, c := range []struct {
		name   string
		change func(i int) Change
		writes func(w *writeCounter) int
	}{
		{"inserts", func(i int) Change { return Change{New: &rows[i], N: i} }, func(w *writeCounter) int { return w.puts }},
		{"removals", func(i int) Change { return Change{Old: &rows[i], N: i} }, func(w *writeCounter) int { return w.deletes }},
	} {
		end := errors.New("the snapshot ended")
		acct := account.NewRequest(t.Context(), tenant.ID{}, account.User).Transaction(func() error { return end }).Statement()
		changes := make([]Change, len(rows))
		for i := range changes {
			changes[i] = c.change(i)
		}
		w := &writeCounter{}
		err := Apply(w, acct, &tbl, "the rows", changes...)
		if !errors.Is(err, end) || c.writes(w) != 1024 {
			t.Errorf("Apply of %d %s = %v after %d writes, want the end after 1024", len(rows), c.name, err, c.writes(w))
		}
	}
}
