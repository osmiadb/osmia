package access

import (
	"bytes"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// factsTable returns the Append-Only table 40 with a tenant column, a TIME
// INDEX, and a column of each type of kinds, which allows NULL when the type
// can, read by a transaction of the tenant ten.
func factsTable(t *testing.T, ten tenant.ID, kinds ...types.Type) Table {
	t.Helper()
	def := catalog.NewTable(40)
	def.AppendOnly = true
	tc, err := def.AddColumn("tenant_id", types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	def.TenantColumn = tc
	at, err := def.AddColumn("at", types.Of(types.Timestamp))
	if err != nil {
		t.Fatal(err)
	}
	def.TimeIndexColumn = at
	for i, k := range kinds {
		if n, err := types.NullableOf(k); err == nil {
			k = n
		}
		if _, err := def.AddColumn("c"+string(rune('a'+i)), k); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := catalog.EncodeDescriptor(def); err != nil {
		t.Fatalf("the table of the test is not valid: %v", err)
	}
	return Table{Def: def, Name: "public.facts", Tenant: ten}
}

// The canonical value of a row of an Append-Only table decodes to the values
// that were encoded, with NULL for each column without a field, and holds no
// field for a NULL. The payload of the value of a column is the payload that
// EqualPayloads gives for the value, so that the Columnar Store compares
// them with the conditions of equality of a scan.
func TestAnAppendedRowDecodesToTheValuesThatWereEncoded(t *testing.T) {
	r := rand.New(rand.NewPCG(seed, 3))
	var kinds []types.Type
	for range 6 {
		kinds = append(kinds, typestest.Type(r, 2))
	}
	tbl := factsTable(t, tenantID(t, "t1"), kinds...)
	d := newColDecoder(tbl.Def, nil)
	for range 500 {
		row := make([]types.Value, len(tbl.Def.Columns))
		row[0] = types.StringValue("t1")
		row[1] = typestest.Value(r, types.Of(types.Timestamp))
		for i := 2; i < len(row); i++ {
			if r.IntN(4) == 0 && tbl.Def.Columns[i].Type.Nullable() {
				row[i] = types.Null()
				continue
			}
			row[i] = typestest.Value(r, tbl.Def.Columns[i].Type)
		}
		a, err := EncodeAppend(tbl, row)
		if err != nil {
			t.Fatalf("EncodeAppend: %v", err)
		}
		cb, err := d.decode(txn.ColumnarBatch{Tenants: []string{"t1"}, Times: []int64{a.row.Time}, Seqs: []uint64{1}, Values: [][]byte{a.row.Value}})
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		got := cb.Row(0, len(row))
		for i := range row {
			if same := types.Equal(got[i], row[i]) || got[i].IsNull() && row[i].IsNull(); !same {
				t.Fatalf("the column %d decodes to %v, want %v", i, got[i], row[i])
			}
			if row[i].IsNull() || i < 2 {
				continue
			}
			p := EqualPayloads(tbl.Def.Columns[i], []types.Value{row[i]})
			if len(p) != 1 || !bytes.Contains(a.row.Value, p[0]) {
				t.Fatalf("the payload of the column %d is not in the value of the row", i)
			}
		}
		if a.row.Time != row[1].AsTimestamp().Micros() || a.row.Tenant != tenantID(t, "t1") {
			t.Fatalf("the row has the time %d and the tenant %v, want %d and t1", a.row.Time, a.row.Tenant, row[1].AsTimestamp().Micros())
		}
	}
}

// reasonOf returns the reason of err, or the zero Error when err has none.
func reasonOf(err error) reasons.Error {
	if e, ok := errors.AsType[*dberr.Error](err); ok {
		return e.Reason()
	}
	return reasons.Error{}
}

// EncodeAppend refuses a NULL in a column that does not allow NULL with
// NOT_NULL_VIOLATION, a row of another tenant than the transaction with
// TENANT_MISMATCH, and a row whose canonical value is larger than 1 MiB with
// SIZE_LIMIT_EXCEEDED. A row of 1 MiB passes.
func TestEncodeAppendChecksTheRow(t *testing.T) {
	tbl := factsTable(t, tenantID(t, "t1"), types.Of(types.String))
	ts, _ := timeval.TimestampFromMicros(5)
	at := types.TimestampValue(ts)
	fixed := len(mustEncode(t, tbl, []types.Value{types.StringValue("t1"), at, types.StringValue("")}).row.Value)
	for _, c := range []struct {
		name string
		row  []types.Value
		want reasons.Error
	}{
		{"a NULL TIME INDEX", []types.Value{types.StringValue("t1"), types.Null(), types.Null()}, reasons.NotNullViolation},
		{"another tenant", []types.Value{types.StringValue("t2"), at, types.Null()}, reasons.TenantMismatch},
		{"a row over 1 MiB", []types.Value{types.StringValue("t1"), at, types.StringValue(strings.Repeat("x", appendRowMaxBytes-fixed+3))}, reasons.SizeLimitExceeded},
	} {
		_, err := EncodeAppend(tbl, c.row)
		if got := reasonOf(err); got != c.want {
			t.Errorf("EncodeAppend of %s = %v, want %s", c.name, err, c.want.Reason())
		}
	}
	last := 0
	for n := appendRowMaxBytes - fixed - 4; n <= appendRowMaxBytes-fixed+4; n++ {
		a, err := EncodeAppend(tbl, []types.Value{types.StringValue("t1"), at, types.StringValue(strings.Repeat("x", n))})
		switch {
		case err == nil:
			if last = len(a.row.Value); last > appendRowMaxBytes {
				t.Fatalf("EncodeAppend took a row of %d bytes, over the limit", last)
			}
		case reasonOf(err) != reasons.SizeLimitExceeded:
			t.Fatalf("EncodeAppend of a string of %d bytes = %v, want SIZE_LIMIT_EXCEEDED", n, err)
		}
	}
	if last != appendRowMaxBytes {
		t.Errorf("the largest row that EncodeAppend took has %d bytes, want %d", last, appendRowMaxBytes)
	}
}

// mustEncode returns the row of tbl with the values row.
func mustEncode(t *testing.T, tbl Table, row []types.Value) AppendRow {
	t.Helper()
	a, err := EncodeAppend(tbl, row)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// The rows of one statement are in at most 64 UTC days: the row of a 65th
// day fails with TX_TOO_LARGE, and the rows of the days that the statement
// already has still pass.
func TestAnAppenderTakesTheRowsOf64Days(t *testing.T) {
	tbl := factsTable(t, tenantID(t, "t1"))
	snap := &accessTestSnap{values: map[string][]byte{}}
	tx := txn.New(snap, &accessTestLeader{counters: map[string]uint64{}}, account.NewRequest(t.Context(), tenantID(t, "t1"), account.User))
	app := NewAppender(tbl)
	row := func(day int64) AppendRow {
		ts, _ := timeval.TimestampFromMicros(day * logentry.MicrosPerDay)
		return mustEncode(t, tbl, []types.Value{types.StringValue("t1"), types.TimestampValue(ts)})
	}
	for d := range int64(appendDaysMax) {
		if err := app.Append(tx, row(d)); err != nil {
			t.Fatalf("the row of the day %d: %v", d, err)
		}
	}
	if err := app.Append(tx, row(appendDaysMax)); reasonOf(err) != reasons.TxTooLarge {
		t.Errorf("the row of the day %d = %v, want TX_TOO_LARGE", appendDaysMax, err)
	}
	if err := app.Append(tx, row(3)); err != nil {
		t.Errorf("a row of a day that the statement has = %v, want it appended", err)
	}
	if err := NewAppender(tbl).Append(tx, row(appendDaysMax)); err != nil {
		t.Errorf("the row of another statement = %v, want it appended", err)
	}
}

// ScanTime reads the rows of the range of the time index values of its
// scan, decodes them, and records the range of the conflicts of the rows of
// the range, with its source.
func TestScanTimeReadsTheRangeAndRecordsIt(t *testing.T) {
	tbl := factsTable(t, tenantID(t, "t1"), types.Of(types.Int64))
	snap := &accessTestSnap{values: map[string][]byte{}, rows: map[uint64][]txn.ColumnarRow{}}
	for i := range int64(10) {
		ts, _ := timeval.TimestampFromMicros(i)
		a := mustEncode(t, tbl, []types.Value{types.StringValue("t1"), types.TimestampValue(ts), types.Int64Value(i)})
		snap.rows[40] = append(snap.rows[40], txn.ColumnarRow{Tenant: "t1", Time: i, Value: a.row.Value})
	}
	tx := txn.New(snap, &accessTestLeader{counters: map[string]uint64{}}, account.NewRequest(t.Context(), tenantID(t, "t1"), account.User))
	tx.Statement(0)
	src := &recordedSource{}
	var got []int64
	err := ScanTime(tx, tbl, TimeScan{Lo: 3, Hi: 6}, src, func(r Row, _ int) (bool, error) {
		got = append(got, r.Values[2].AsInt64())
		return len(got) < 3, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []int64{3, 4, 5}) {
		t.Errorf("the scan read %v, want the first 3 rows of the range", got)
	}
	lower, upper, err := txn.ColumnarRange(tbl.Def, tbl.Tenant, 3, 6)
	if err != nil {
		t.Fatal(err)
	}
	reads := tx.Reads()
	if len(reads) != 1 || !bytes.Equal(reads[0].Lower, lower) || !bytes.Equal(reads[0].Upper, upper) {
		t.Errorf("the scan recorded the reads %v, want the range of the time index values from 3 up to 6", reads)
	}
	if err := ScanTime(tx, tbl, TimeScan{Lo: 7, Hi: 6}, src, func(Row, int) (bool, error) { return true, nil }); err != nil || len(tx.Reads()) != 1 {
		t.Errorf("an empty range read %v and recorded %v, want nothing", err, tx.Reads())
	}
	if FullTimeScan.Lo != math.MinInt64 || FullTimeScan.Hi != math.MaxInt64 {
		t.Errorf("FullTimeScan = %+v, want every time index value", FullTimeScan)
	}
}

// recordedSource is the source of the reads of a test.
type recordedSource struct{}

func (*recordedSource) ReadName() txn.ReadName {
	return txn.ReadName{Schema: "public", Object: "facts", KeyType: KeyTypeTimeIndex}
}

// The indexes of a read of an Append-Only table that skip row groups are in
// the byte order of their names, once each.
func TestFilterIndexNamesAreInByteOrder(t *testing.T) {
	tbl := factsTable(t, tenant.ID{}, types.Of(types.Int64), types.Of(types.String), types.Of(types.Int64))
	if got, want := FilterIndexNames(tbl.Def, []int{4, 2, 3, 2}), []string{"ca", "cb", "cc"}; !slices.Equal(got, want) {
		t.Errorf("FilterIndexNames = %v, want %v", got, want)
	}
}

// ScanTimeBatches decodes the columns of its scan alone: a row holds NULL in
// the others, and its bytes count the fields of the columns that it holds,
// without their IDs. Select gets the columns of Filter, and the rows that it
// keeps are the rows of the batches, in their order, with the sequence
// numbers of the snapshot. The scan reads in reverse when it asks for it.
func TestScanTimeBatchesDecodesTheColumnsOfTheScan(t *testing.T) {
	tbl := factsTable(t, tenantID(t, "t1"), types.Of(types.Int64), types.Of(types.String))
	snap := &accessTestSnap{values: map[string][]byte{}, rows: map[uint64][]txn.ColumnarRow{}}
	for i := range int64(10) {
		ts, _ := timeval.TimestampFromMicros(i)
		a := mustEncode(t, tbl, []types.Value{types.StringValue("t1"), types.TimestampValue(ts), types.Int64Value(i), types.StringValue(strings.Repeat("s", int(i)))})
		snap.rows[40] = append(snap.rows[40], txn.ColumnarRow{Tenant: "t1", Time: i, Value: a.row.Value})
	}
	tx := txn.New(snap, &accessTestLeader{counters: map[string]uint64{}}, account.NewRequest(t.Context(), tenantID(t, "t1"), account.User))
	var filtered [][]bool
	s := TimeScan{Lo: math.MinInt64, Hi: math.MaxInt64, Reverse: true, Columns: []int{3}, Filter: []int{2}, Select: func(b *ColBatch) error {
		var decoded []bool
		for _, v := range b.Cols {
			decoded = append(decoded, v != nil)
		}
		filtered = append(filtered, decoded)
		kept := b.Sel[:0]
		for _, i := range b.Sel {
			if b.Cols[2].Ints[i]%3 == 0 {
				kept = append(kept, i)
			}
		}
		b.Sel = kept
		return nil
	}}
	var ns []int64
	var seqs []uint64
	err := ScanTimeBatches(tx, tbl, s, func(b *ColBatch) (bool, error) {
		for _, i := range b.Sel {
			row := b.Row(int(i), len(tbl.Def.Columns))
			if !row[0].IsNull() || !row[1].IsNull() || row[2].IsNull() {
				t.Fatalf("the row %v holds other columns than those of the scan and of Select", row)
			}
			n := row[2].AsInt64()
			if want := 1 + varintLen(n) + 1 + int(n); b.Bytes[i] != want {
				t.Errorf("the row %d has %d bytes, want %d: the headers and the payloads of its two columns", n, b.Bytes[i], want)
			}
			ns, seqs = append(ns, n), append(seqs, b.Seqs[i])
		}
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ns, []int64{9, 6, 3, 0}) || !slices.Equal(seqs, []uint64{10, 7, 4, 1}) {
		t.Errorf("the scan gave the rows %v with the sequence numbers %v, want [9 6 3 0] and [10 7 4 1]", ns, seqs)
	}
	if len(filtered) == 0 || !slices.Equal(filtered[0], []bool{false, false, true, false}) {
		t.Errorf("Select got the columns %v, want the column of Filter alone", filtered)
	}
}
