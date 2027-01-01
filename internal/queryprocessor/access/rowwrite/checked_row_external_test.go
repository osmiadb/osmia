package rowwrite_test

import (
	"bytes"
	"errors"
	"maps"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/keyspace"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/rowwrite"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type spyTableWriter struct {
	keys     map[string][]byte
	reads    int
	writes   int
	rowIDs   int
	requires int
	truncs   int
}

func newSpyTableWriter() *spyTableWriter {
	return &spyTableWriter{keys: map[string][]byte{}}
}

func (w *spyTableWriter) resetCounters() {
	w.reads = 0
	w.writes = 0
	w.rowIDs = 0
	w.requires = 0
	w.truncs = 0
}

func (w *spyTableWriter) assertUntouched(t *testing.T, label string, before map[string][]byte) {
	t.Helper()
	if w.reads != 0 || w.writes != 0 || w.rowIDs != 0 || w.requires != 0 || w.truncs != 0 {
		t.Fatalf("%s touched writer: reads=%d writes=%d rowIDs=%d requires=%d truncs=%d", label, w.reads, w.writes, w.rowIDs, w.requires, w.truncs)
	}
	if !maps.EqualFunc(before, w.keys, bytes.Equal) {
		t.Fatalf("%s mutated buffered KV keys", label)
	}
}

func (w *spyTableWriter) Get(_ catalog.ReadSource, key []byte) ([]byte, bool, error) {
	w.reads++
	v, ok := w.keys[string(key)]
	return bytes.Clone(v), ok, nil
}

func (w *spyTableWriter) Lookup(key []byte) ([]byte, bool, error) {
	w.reads++
	v, ok := w.keys[string(key)]
	return bytes.Clone(v), ok, nil
}

func (w *spyTableWriter) RecordReadKey(catalog.ReadSource, []byte) error {
	w.reads++
	return nil
}

func (w *spyTableWriter) Scan(_ catalog.ReadSource, _, _ []byte, _ func(key, value []byte) error) error {
	w.reads++
	return nil
}

func (w *spyTableWriter) Put(key, value []byte) error {
	w.writes++
	w.keys[string(key)] = bytes.Clone(value)
	return nil
}

func (w *spyTableWriter) Delete(key []byte) error {
	w.writes++
	delete(w.keys, string(key))
	return nil
}

func (w *spyTableWriter) PutRow(key, value []byte, _ txn.Rows) error {
	w.writes++
	w.keys[string(key)] = bytes.Clone(value)
	return nil
}

func (w *spyTableWriter) DeleteRow(key []byte, _ txn.Rows) error {
	w.writes++
	delete(w.keys, string(key))
	return nil
}

func (w *spyTableWriter) DeleteRange(lower []byte, upper opt.Val[[]byte]) error {
	w.writes++
	up, hasUpper := upper.Get()
	for k := range w.keys {
		if k >= string(lower) && (!hasUpper || k < string(up)) {
			delete(w.keys, k)
		}
	}
	return nil
}

func (w *spyTableWriter) SetBitmapBit([]byte, uint16) error {
	w.writes++
	return nil
}

func (w *spyTableWriter) ClearBitmapBit([]byte, uint16) error {
	w.writes++
	return nil
}

func (w *spyTableWriter) TakeRowID(catalog.ObjectID, keyspace.Tenant) (uint64, error) {
	w.rowIDs++
	return uint64(w.rowIDs), nil
}

func (w *spyTableWriter) Wrote(key []byte) bool {
	_, ok := w.keys[string(key)]
	return ok
}

func (w *spyTableWriter) Require(txn.Precondition) { w.requires++ }

func (w *spyTableWriter) Truncated(*catalog.Table, tenant.Key) { w.truncs++ }

func (w *spyTableWriter) HasTruncated(catalog.ObjectID, tenant.Key) bool { return false }

func makeProbeTable(t *testing.T, id catalog.ObjectID, shared, unique bool) codec.Table {
	t.Helper()
	def := catalog.NewTable(id)
	def.Shared = shared
	idCol, err := def.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	uCol, err := def.AddColumn("u", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	if err := def.SetPrimaryKey("_pkey", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	if unique {
		if _, err := def.AddUnique("u_key", []catalog.ColumnID{uCol}); err != nil {
			t.Fatal(err)
		}
	}
	return codec.Prepare(catalog.TableRef{Def: def, Name: "public.probe"})
}

func wantInternal(t *testing.T, label string, err error) {
	t.Helper()
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.Internal {
		t.Fatalf("%s = %v, want INTERNAL", label, err)
	}
}

func TestExternalRejectsInvalidAndMissingCheckedRow(t *testing.T) {
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	cases := []struct {
		name   string
		id     catalog.ObjectID
		shared bool
		unique bool
	}{
		{name: "shared_indexless", id: 700, shared: true, unique: false},
		{name: "shared_unique", id: 701, shared: true, unique: true},
		{name: "regular", id: 702, shared: false, unique: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tbl := makeProbeTable(t, tc.id, tc.shared, tc.unique)
			w := newSpyTableWriter()
			validRow, err := rowwrite.NewCheckedRow(tbl, []types.Value{types.Int64Value(1), types.Int64Value(10)}, nil, func([]types.Value) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			movedRow, err := rowwrite.NewCheckedRow(tbl, []types.Value{types.Int64Value(2), types.Int64Value(20)}, nil, func([]types.Value) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			if err := rowwrite.Apply(w, acct, &tbl, "VALUES", rowwrite.Change{New: opt.Some(validRow), N: 0}); err != nil {
				t.Fatal(err)
			}
			st, err := tbl.DecodeStored(validRow.Key(), w.keys[string(validRow.Key())])
			if err != nil {
				t.Fatal(err)
			}
			oldKV, err := st.Row(nil, codec.Every())
			if err != nil {
				t.Fatal(err)
			}

			checks := []struct {
				name string
				run  func() error
			}{
				{
					name: "apply_zero",
					run: func() error {
						return rowwrite.Apply(w, acct, &tbl, "VALUES", rowwrite.Change{New: opt.Some(rowwrite.CheckedRow{}), N: 0})
					},
				},
				{
					name: "apply_second_zero_after_valid_move",
					run: func() error {
						return rowwrite.Apply(w, acct, &tbl, "UPDATE",
							rowwrite.Change{Old: opt.Some(oldKV), New: opt.Some(movedRow), N: 0},
							rowwrite.Change{New: opt.Some(rowwrite.CheckedRow{}), N: 1},
						)
					},
				},
				{
					name: "checks_apply_zero",
					run: func() error {
						var c rowwrite.Checks
						if err := c.Apply(w, acct, &tbl, "VALUES", rowwrite.Change{New: opt.Some(rowwrite.CheckedRow{}), N: 0}); err != nil {
							return err
						}
						return c.Finish(w, acct)
					},
				},
				{
					name: "apply_row_zero",
					run: func() error {
						return rowwrite.ApplyRow(w, acct, &tbl, "VALUES", rowwrite.Change{New: opt.Some(rowwrite.CheckedRow{}), N: 0})
					},
				},
				{
					name: "apply_row_old_with_zero_new",
					run: func() error {
						return rowwrite.ApplyRow(w, acct, &tbl, "UPDATE", rowwrite.Change{Old: opt.Some(oldKV), New: opt.Some(rowwrite.CheckedRow{}), N: 0})
					},
				},
				{
					name: "apply_row_empty_change",
					run: func() error {
						return rowwrite.ApplyRow(w, acct, &tbl, "VALUES", rowwrite.Change{})
					},
				},
				{
					name: "apply_row_missing_new_with_old",
					run: func() error {
						return rowwrite.ApplyRow(w, acct, &tbl, "DELETE", rowwrite.Change{Old: opt.Some(oldKV), N: 0})
					},
				},
				{
					name: "write_backfill_column_row_zero",
					run: func() error {
						_, err := rowwrite.WriteBackfillColumnRow(w, &tbl, oldKV, rowwrite.CheckedRow{})
						return err
					},
				},
			}

			for _, ch := range checks {
				t.Run(ch.name, func(t *testing.T) {
					before := maps.Clone(w.keys)
					w.resetCounters()
					err := ch.run()
					wantInternal(t, ch.name, err)
					w.assertUntouched(t, ch.name, before)
				})
			}
		})
	}
}
