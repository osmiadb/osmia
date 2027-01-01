package rowwrite

import (
	"bytes"
	"errors"
	"maps"
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/testkit/workmeter"
)

func TestCheckedRowConstructorsOrderAndAccessors(t *testing.T) {
	tbl := accounts(t, 90)
	vals := []types.Value{
		types.Int64Value(1),
		types.StringValue("alice"),
		types.Int64Value(42),
		types.BoolValue(true),
		types.Null(),
	}

	t.Run("nil_check_rejected_with_internal", func(t *testing.T) {
		_, err := NewCheckedRow(tbl, vals, nil, nil)
		wantReason(t, "NewCheckedRow(nil)", err, reasons.Internal)

		seed := &memTxn{keys: map[string][]byte{}}
		if err := Apply(seed, statement(t), &tbl, "VALUES", Change{New: checked(t, tbl, vals)}); err != nil {
			t.Fatal(err)
		}
		oldKV := storedRow(t, seed, tbl, vals)
		_, err = NewCheckedRowFrom(tbl, oldKV, vals, []bool{true, true, true, true, true}, nil, nil, nil)
		wantReason(t, "NewCheckedRowFrom(nil)", err, reasons.Internal)
	})

	t.Run("encode_runs_before_check_and_leaves_no_writes", func(t *testing.T) {
		m := newRecordingBitmapMemTxn()
		keysBefore := maps.Clone(m.keys)
		countersBefore := maps.Clone(m.counters)

		badVals := []types.Value{
			types.Int64Value(2),
			types.Null(), // NOT NULL violation on owner
			types.Int64Value(-1),
			types.BoolValue(true),
			types.Null(),
		}
		called := false
		_, err := NewCheckedRow(tbl, badVals, nil, func([]types.Value) error {
			called = true
			return errors.New("check must not run after encode error")
		})
		wantReason(t, "NewCheckedRow encode error precedence", err, reasons.NotNullViolation)
		if called {
			t.Fatal("NewCheckedRow called check callback after EncodeOmit failed")
		}
		if !maps.EqualFunc(keysBefore, m.keys, bytes.Equal) || !maps.Equal(countersBefore, m.counters) {
			t.Fatal("NewCheckedRow failure modified KV state or counters")
		}

		// Seed row 1 for NewCheckedRowFrom checks.
		if err := Apply(m, statement(t), &tbl, "VALUES", Change{New: checked(t, tbl, vals)}); err != nil {
			t.Fatal(err)
		}
		oldKV := storedRow(t, m, tbl, vals)
		keysBefore = maps.Clone(m.keys)
		countersBefore = maps.Clone(m.counters)

		badUpdate := []types.Value{
			types.Int64Value(1),
			types.Null(), // NOT NULL violation on written owner column
			types.Int64Value(-5),
			types.BoolValue(true),
			types.Null(),
		}
		called = false
		_, err = NewCheckedRowFrom(tbl, oldKV, badUpdate, []bool{false, true, true, false, false}, nil, nil, func([]types.Value) error {
			called = true
			return errors.New("check must not run after encode error")
		})
		wantReason(t, "NewCheckedRowFrom encode error precedence", err, reasons.NotNullViolation)
		if called {
			t.Fatal("NewCheckedRowFrom called check callback after EncodeFrom failed")
		}
		if !maps.EqualFunc(keysBefore, m.keys, bytes.Equal) || !maps.Equal(countersBefore, m.counters) {
			t.Fatal("NewCheckedRowFrom failure modified KV state or counters")
		}
	})

	t.Run("check_receives_stored_values_and_blocks_invalid_rows", func(t *testing.T) {
		var seen []types.Value
		calls := 0
		checkErr := dberrCheckViolation()
		_, err := NewCheckedRow(tbl, vals, []catalog.ColumnID{5}, func(stored []types.Value) error {
			calls++
			seen = stored
			return checkErr
		})
		if !errors.Is(err, checkErr) {
			t.Fatalf("NewCheckedRow check error = %v, want %v", err, checkErr)
		}
		if calls != 1 {
			t.Fatalf("NewCheckedRow(err) check calls = %d, want 1", calls)
		}
		if len(seen) != len(vals) || seen[2].AsInt64() != 42 || seen[1].AsString() != "alice" {
			t.Fatalf("NewCheckedRow check saw %v, want stored values %v", seen, vals)
		}

		// Valid NewCheckedRow with omit preserves missing column ID and matches accessors.
		tblOmit := accounts(t, 92)
		tblOmit.Def.Columns[4].Stage = catalog.StageWriteOnly
		tblOmit.Def.Columns[4].HasOriginDefault = true
		raw, err := codec.EncodeOmit(tblOmit, vals, []catalog.ColumnID{5})
		if err != nil {
			t.Fatal(err)
		}
		calls = 0
		cr, err := NewCheckedRow(tblOmit, vals, []catalog.ColumnID{5}, func([]types.Value) error {
			calls++
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if calls != 1 {
			t.Fatalf("NewCheckedRow(ok) check calls = %d, want 1", calls)
		}
		if !bytes.Equal(cr.Key(), raw.Key()) || !bytes.Equal(cr.Value(), raw.Value()) || cr.Size() != raw.Size() || cr.RowID() != raw.RowID() {
			t.Fatalf("CheckedRow accessors disagree with codec.EncodeOmit result")
		}
		if !cr.Row().IsMissing(5) {
			t.Fatalf("CheckedRow.Row().Missing() = %v, want column 5", cr.Row().Missing())
		}
		if cr.Values()[1].AsString() != "alice" || cr.Values()[2].AsInt64() != 42 {
			t.Fatalf("CheckedRow.Values() = %v, want %v", cr.Values(), vals)
		}

		// NewCheckedRowFrom passes preserved old columns and newly written columns to check.
		m := newRecordingBitmapMemTxn()
		if err := Apply(m, statement(t), &tblOmit, "VALUES", Change{New: opt.Some(cr)}); err != nil {
			t.Fatal(err)
		}
		oldKV := storedRow(t, m, tblOmit, vals)
		updatedVals := []types.Value{
			types.Int64Value(1),
			oldKV.Values()[1],
			types.Int64Value(99),
			types.BoolValue(false),
			types.Null(),
		}
		seen = nil
		calls = 0
		_, err = NewCheckedRowFrom(tblOmit, oldKV, updatedVals, []bool{false, false, true, true, false}, nil, nil, func(stored []types.Value) error {
			calls++
			seen = stored
			return checkErr
		})
		if !errors.Is(err, checkErr) {
			t.Fatalf("NewCheckedRowFrom check error = %v, want %v", err, checkErr)
		}
		if calls != 1 {
			t.Fatalf("NewCheckedRowFrom(err) check calls = %d, want 1", calls)
		}
		if seen[1].AsString() != "alice" || seen[2].AsInt64() != 99 || seen[3].AsBool() != false {
			t.Fatalf("NewCheckedRowFrom check saw %v, want preserved owner=alice and updated balance=99 active=false", seen)
		}
		calls = 0
		if _, err := NewCheckedRowFrom(tblOmit, oldKV, updatedVals, []bool{false, false, true, true, false}, nil, nil, func([]types.Value) error {
			calls++
			return nil
		}); err != nil {
			t.Fatalf("NewCheckedRowFrom(ok): %v", err)
		}
		if calls != 1 {
			t.Fatalf("NewCheckedRowFrom(ok) check calls = %d, want 1", calls)
		}

		// NewBackfillCheckedRowFrom encodes without a CHECK callback.
		bf, err := NewBackfillCheckedRowFrom(tblOmit, oldKV, updatedVals, []bool{false, false, true, true, false}, nil, nil)
		if err != nil {
			t.Fatalf("NewBackfillCheckedRowFrom: %v", err)
		}
		if bf.Values()[1].AsString() != "alice" || bf.Values()[2].AsInt64() != 99 {
			t.Fatalf("NewBackfillCheckedRowFrom values = %v, want owner=alice balance=99", bf.Values())
		}
	})
}

func dberrCheckViolation() error {
	return errSyntheticCheck
}

var errSyntheticCheck = errors.New("synthetic CHECK_VIOLATION")

type workCountWriter struct {
	*recordingBitmapMemTxn
	rowPuts     uint64
	kvReads     uint64
	pkFreeReads uint64
}

func newWorkCountWriter() *workCountWriter {
	return &workCountWriter{recordingBitmapMemTxn: newRecordingBitmapMemTxn()}
}

func (w *workCountWriter) resetCounts() {
	w.rowPuts = 0
	w.kvReads = 0
	w.pkFreeReads = 0
	w.resetCounters()
}

func (w *workCountWriter) PutRow(key, value []byte, r txn.Rows) error {
	w.rowPuts++
	return w.recordingBitmapMemTxn.PutRow(key, value, r)
}

func (w *workCountWriter) Get(src catalog.ReadSource, key []byte) ([]byte, bool, error) {
	w.kvReads++
	if src != nil && src.ReadName().KeyType == catalog.KeyTypePrimaryKey {
		w.pkFreeReads++
	}
	return w.recordingBitmapMemTxn.Get(src, key)
}

func (w *workCountWriter) Lookup(key []byte) ([]byte, bool, error) {
	w.kvReads++
	return w.recordingBitmapMemTxn.Lookup(key)
}

func (w *workCountWriter) Scan(src catalog.ReadSource, lower, upper []byte, fn func(key, value []byte) error) error {
	w.kvReads++
	return w.recordingBitmapMemTxn.Scan(src, lower, upper, fn)
}

func TestWorkCheckedRowApplyLinearWrites(t *testing.T) {
	tbl := accounts(t, 91)
	sizes := workmeter.Sizes{Small: 10, Large: 100}

	rowVals := func(id, balance int64) []types.Value {
		return []types.Value{
			types.Int64Value(id),
			types.StringValue("o"),
			types.Int64Value(balance),
			types.BoolValue(true),
			types.Null(),
		}
	}

	seedRows := func(t *testing.T, w *workCountWriter, n int) []codec.KVRow {
		t.Helper()
		seed := make([]Change, n)
		for i := range n {
			seed[i] = Change{New: checked(t, tbl, rowVals(int64(i+1), 0)), N: i}
		}
		if err := Apply(w, statement(t), &tbl, "VALUES", seed...); err != nil {
			t.Fatalf("seed Apply(%d): %v", n, err)
		}
		olds := make([]codec.KVRow, n)
		for i := range n {
			olds[i] = storedRow(t, w, tbl, rowVals(int64(i+1), 0))
		}
		return olds
	}

	buildUpdates := func(t *testing.T, olds []codec.KVRow, balance int64) []Change {
		t.Helper()
		changes := make([]Change, len(olds))
		written := []bool{false, false, true, false, false}
		for i, old := range olds {
			nextVals := []types.Value{
				types.Int64Value(int64(i + 1)),
				types.StringValue("o"),
				types.Int64Value(balance),
				types.BoolValue(true),
				types.Null(),
			}
			cr, err := NewCheckedRowFrom(tbl, old, nextVals, written, nil, nil, allowAllCheck)
			if err != nil {
				t.Fatalf("NewCheckedRowFrom(%d): %v", i, err)
			}
			changes[i] = Change{Old: opt.Some(old), New: opt.Some(cr), N: i}
		}
		return changes
	}

	for _, mode := range []string{"cold", "warm"} {
		t.Run(mode, func(t *testing.T) {
			measureUpdate := func(n int) (puts, reads uint64) {
				w := newWorkCountWriter()
				olds := seedRows(t, w, n)
				balance := int64(1)
				if mode == "warm" {
					if err := Apply(w, statement(t), &tbl, "UPDATE", buildUpdates(t, olds, 1)...); err != nil {
						t.Fatalf("warmup UPDATE(%d): %v", n, err)
					}
					for i := range n {
						olds[i] = storedRow(t, w, tbl, rowVals(int64(i+1), 1))
					}
					balance = 2
				}
				changes := buildUpdates(t, olds, balance)
				w.resetCounts()
				if err := Apply(w, statement(t), &tbl, "UPDATE", changes...); err != nil {
					t.Fatalf("measured UPDATE(%d): %v", n, err)
				}
				return w.rowPuts, w.kvReads
			}

			workmeter.Check(t, mode+"/update_row_puts", sizes, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
				puts, _ := measureUpdate(n)
				if puts != uint64(n) {
					t.Fatalf("%s update_row_puts(%d) = %d, want %d", mode, n, puts, n)
				}
				return puts
			})

			workmeter.Check(t, mode+"/update_kv_reads", sizes, workmeter.Flat{Slack: 0}, func(n int) uint64 {
				_, reads := measureUpdate(n)
				if reads != 0 {
					t.Fatalf("%s update_kv_reads(%d) = %d, want 0", mode, n, reads)
				}
				return reads
			})

			// Positive control: INSERT triggers one primary-key free() read per row
			// so the read counter cannot pass vacuously.
			workmeter.Check(t, mode+"/insert_pk_free_reads", sizes, workmeter.Proportional{Factor: 10}, func(n int) uint64 {
				w := newWorkCountWriter()
				startID := int64(1)
				if mode == "warm" {
					warm := make([]Change, n)
					for i := range n {
						warm[i] = Change{New: checked(t, tbl, rowVals(int64(i+1), 0)), N: i}
					}
					if err := Apply(w, statement(t), &tbl, "VALUES", warm...); err != nil {
						t.Fatalf("warmup INSERT(%d): %v", n, err)
					}
					startID = int64(n + 1)
				}
				inserts := make([]Change, n)
				for i := range n {
					inserts[i] = Change{New: checked(t, tbl, rowVals(startID+int64(i), 0)), N: i}
				}
				w.resetCounts()
				if err := Apply(w, statement(t), &tbl, "VALUES", inserts...); err != nil {
					t.Fatalf("measured INSERT(%d): %v", n, err)
				}
				if w.pkFreeReads != uint64(n) {
					t.Fatalf("%s insert_pk_free_reads(%d) = %d, want %d", mode, n, w.pkFreeReads, n)
				}
				if w.rowPuts != uint64(n) {
					t.Fatalf("%s insert_row_puts(%d) = %d, want %d", mode, n, w.rowPuts, n)
				}
				return w.pkFreeReads
			})
		})
	}
}
