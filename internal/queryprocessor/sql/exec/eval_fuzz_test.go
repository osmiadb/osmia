package exec

import (
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"testing"
	"uuid"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/access"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

const execFuzzSentinel = "osmia_exec_fuzz_sentinel_673"

func newEvalFuzzFixture(t testing.TB) (*catalog.Table, *pageTestTxn) {
	t.Helper()
	dec18_4 := typestest.Must(types.DecimalOf(18, 4))
	metaT := typestest.Must(types.StructOf([]types.Field{
		{Name: "city", Type: types.Of(types.String)},
		{Name: "rank", Type: typestest.Nullable(types.Of(types.Int64))},
	}))
	tagsT := typestest.Must(types.ArrayOf(types.Of(types.String)))
	attrsT := typestest.Must(types.MapOf(types.Of(types.String), types.Of(types.Int64)))
	tidT := types.NominalOf(types.NominalTarget{ID: 7, Schema: "public", Name: "item_id"}, types.Of(types.Int64))

	cols := []catalog.Column{
		{Name: "flag", Type: types.Of(types.Bool)},
		{Name: "u", Type: types.Of(types.Uint64)},
		{Name: "score", Type: typestest.Nullable(types.Of(types.Float64))},
		{Name: "amt", Type: typestest.Nullable(dec18_4)},
		{Name: "name", Type: typestest.Nullable(types.Of(types.String))},
		{Name: "raw", Type: types.Of(types.Bytes)},
		{Name: "uid", Type: types.Of(types.UUID)},
		{Name: "ts", Type: types.Of(types.Timestamp)},
		{Name: "d", Type: types.Of(types.Date)},
		{Name: "span", Type: types.Of(types.Interval)},
		{Name: "doc", Type: typestest.Nullable(types.Of(types.JSON))},
		{Name: "tags", Type: tagsT},
		{Name: "meta", Type: metaT},
		{Name: "attrs", Type: attrsT},
		{Name: "nid", Type: tidT},
	}

	d1, _ := decimal.Parse("12.3400")
	d2, _ := decimal.Parse("-0.0001")
	u1, _ := uuid.Parse("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091")
	u2, _ := uuid.Parse("0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8092")
	ts1, _ := timeval.ParseTimestamp("2026-01-15T09:00:00+09:00")
	ts2, _ := timeval.ParseTimestamp("2026-03-08T01:30:00-05:00")
	dt1, _ := timeval.ParseDate("2026-01-15")
	dt2, _ := timeval.ParseDate("2000-02-29")
	iv1, _ := timeval.ParseInterval("1 day 2 hours")
	iv2, _ := timeval.ParseInterval("-30 seconds")
	j1 := typestest.JSON(`{"a":1,"b":"ok","c":[true,null,2.5]}`)
	j2 := typestest.JSON(`{"a":1.0,"d":{"k":"v"}}`)
	m1, _ := types.MapValue([]types.Value{types.StringValue("k"), types.StringValue("z")}, []types.Value{types.Int64Value(1), types.Int64Value(-2)})
	m2, _ := types.MapValue(nil, nil)

	rows := [][]types.Value{
		{
			types.Int64Value(1), types.BoolValue(true), types.Uint64Value(10), types.Float64Value(1.5),
			types.DecimalValue(d1), types.StringValue("Tokyo"), types.BytesValue("\x00\xff"), types.UUIDValue(u1),
			types.TimestampValue(ts1), types.DateValue(dt1), types.IntervalValue(iv1), j1,
			types.ArrayValue([]types.Value{types.StringValue("x"), types.StringValue("y")}),
			types.StructValue([]types.Value{types.StringValue("Tokyo"), types.Int64Value(3)}),
			m1, types.Int64Value(101),
		},
		{
			types.Int64Value(2), types.BoolValue(false), types.Uint64Value(math.MaxUint64), types.Float64Value(math.Copysign(0, -1)),
			types.DecimalValue(d2), types.StringValue("大阪"), types.BytesValue("ok"), types.UUIDValue(u2),
			types.TimestampValue(ts2), types.DateValue(dt2), types.IntervalValue(iv2), j2,
			types.ArrayValue(nil),
			types.StructValue([]types.Value{types.StringValue("Osaka"), types.Null()}),
			m2, types.Int64Value(202),
		},
		{
			types.Int64Value(3), types.BoolValue(true), types.Uint64Value(0), types.Null(),
			types.Null(), types.Null(), types.BytesValue(""), types.UUIDValue(u1),
			types.TimestampValue(ts1), types.DateValue(dt1), types.IntervalValue(iv1), types.Null(),
			types.ArrayValue([]types.Value{types.StringValue("z")}),
			types.StructValue([]types.Value{types.StringValue("Kobe"), types.Int64Value(1)}),
			m1, types.Int64Value(303),
		},
	}
	tbl := catalog.NewTable(42)
	idCol, err := tbl.AddColumn("id", types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cols {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{idCol}); err != nil {
		t.Fatal(err)
	}
	tx := newPageTestTxn(oneTable{t: tbl})
	at := access.Table{TableRef: catalog.TableRef{Def: tbl}}
	for _, row := range rows {
		k, v, err := at.EncodeRow(row)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Put(k, v); err != nil {
			t.Fatal(err)
		}
	}
	return tbl, tx
}

func decodeFuzzParam(data []byte, entry bind.ParamEntry) (types.Value, bool, error) {
	if len(data) == 0 {
		return types.Null(), true, nil
	}
	if data[0]%7 == 0 {
		return types.Null(), false, nil
	}
	t := entry.Type.NonNull()
	switch t.Kind() {
	case types.Bool:
		return types.BoolValue(data[0]&1 == 1), false, nil
	case types.Int64:
		var buf [8]byte
		copy(buf[:], data)
		return types.Int64Value(int64(binary.LittleEndian.Uint64(buf[:]))), false, nil
	case types.Uint64:
		var buf [8]byte
		copy(buf[:], data)
		return types.Uint64Value(binary.LittleEndian.Uint64(buf[:])), false, nil
	case types.Float64:
		var buf [8]byte
		copy(buf[:], data)
		f := math.Float64frombits(binary.LittleEndian.Uint64(buf[:]))
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return types.Value{}, false, dberr.New(reasons.ValueOutOfRange, "float64 parameter is NaN or infinite")
		}
		return types.Float64Value(f), false, nil
	case types.Decimal:
		d, err := decimal.Parse(string(data))
		if err != nil {
			return types.Value{}, false, types.ValueError(err)
		}
		if !entry.AnyDecimal() && !d.FitsIn(t.Precision(), t.Scale()) {
			return types.Value{}, false, dberr.New(reasons.ValueOutOfRange, "decimal parameter out of range")
		}
		return types.DecimalValue(d), false, nil
	case types.String:
		return types.StringValue(string(data)), false, nil
	case types.Bytes:
		return types.BytesValue(string(data)), false, nil
	case types.UUID:
		var u uuid.UUID
		copy(u[:], data)
		return types.UUIDValue(u), false, nil
	case types.Timestamp:
		ts, err := timeval.ParseTimestamp(string(data))
		if err != nil {
			return types.Value{}, false, err
		}
		return types.TimestampValue(ts), false, nil
	case types.Date:
		d, err := timeval.ParseDate(string(data))
		if err != nil {
			return types.Value{}, false, err
		}
		return types.DateValue(d), false, nil
	case types.Interval:
		iv, err := timeval.ParseInterval(string(data))
		if err != nil {
			return types.Value{}, false, err
		}
		return types.IntervalValue(iv), false, nil
	case types.Nominal:
		base, ok := t.BaseType()
		if !ok {
			return types.Null(), true, nil
		}
		sub := entry
		sub.Type = base
		return decodeFuzzParam(data, sub)
	case types.Array:
		return types.ArrayValue([]types.Value{types.StringValue(string(data))}), false, nil
	case types.JSON, types.Struct, types.Map:
		return types.Null(), true, nil
	}
	return types.Null(), true, nil
}

func checkEvalErr(t *testing.T, label string, err error) {
	t.Helper()
	if err == nil {
		return
	}
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok {
		t.Fatalf("%s returned non-dberr %T: %v", label, err, err)
	}
	if e.Reason() == reasons.Internal {
		t.Fatalf("%s returned INTERNAL: %v", label, err)
	}
	if strings.Contains(e.Error(), execFuzzSentinel) {
		t.Fatalf("%s leaked sentinel into message: %q", label, e.Error())
	}
}

func runEvalSQL(t *testing.T, tx *pageTestTxn, sql string, rawParam []byte) {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		checkEvalErr(t, "parse", perr.DBError())
		return
	}
	c := bind.Catalog{Uses: tx.cat, Reads: tx.cat}
	bound, err := bind.Bind(parsed, c, bind.Request{Query: true, ReadOnly: true})
	if err != nil {
		checkEvalErr(t, "bind", err)
		return
	}
	vals := make([]types.Value, len(bound.Params))
	for i, entry := range bound.Params {
		v, omitted, derr := decodeFuzzParam(rawParam, entry)
		if derr != nil {
			checkEvalErr(t, "param", derr)
			return
		}
		if omitted {
			if entry.Required {
				return
			}
			vals[i] = types.Null()
			continue
		}
		if v.IsNull() && entry.Exact && !entry.Type.Nullable() {
			return
		}
		if !v.IsNull() && entry.Type.Kind() == types.String {
			// Invalid UTF-8 is rejected before execution at the wire boundary.
			if err := entry.Type.Check(v); err != nil {
				return
			}
		}
		vals[i] = v
	}
	omitted, merr := bind.MaskOf(bound.Optionals, bound.Params, func(int) bool { return false })
	if merr != nil {
		checkEvalErr(t, "mask", merr)
		return
	}
	p := plan.Build(bound.Statement)
	acct := newMemAcct(t, nil)
	var cols []Column
	sink := &sinkRows{
		onRow: func(_ int, row []types.Value) error {
			if len(row) != len(cols) {
				t.Fatalf("query %q row width = %d, want %d", sql, len(row), len(cols))
			}
			return nil
		},
	}
	_, err = StreamPage(tx, acct, p, &bind.ParamValues{Values: vals, Omitted: omitted}, &pageTestLeader{}, PageRequest{}, &captureCols{sink: sink, cols: &cols})
	if err != nil {
		checkEvalErr(t, "exec("+sql+")", err)
	}
}

type captureCols struct {
	sink *sinkRows
	cols *[]Column
}

func (c *captureCols) Columns(cols []Column) error {
	*c.cols = cols
	return c.sink.Columns(cols)
}

func (c *captureCols) Row(values []types.Value) error {
	return c.sink.Row(values)
}

func FuzzEvalParameterizedQueries(f *testing.F) {
	queries := []string{
		"SELECT id + $p1, id - $p1, id * $p1, id / $p1, id % $p1, -$p1 FROM t ORDER BY id",
		"SELECT amt + $p1, amt / $p1, CAST(amt AS Nullable(STRING)), CAST(amt AS Nullable(INT64)) FROM t ORDER BY id",
		"SELECT score + $p1, score / $p1, CAST(score AS Nullable(DECIMAL(18, 4))), CAST(score AS Nullable(STRING)) FROM t ORDER BY id",
		"SELECT CAST($p1 AS Nullable(INT64)), CAST($p1 AS Nullable(DECIMAL(10, 2))), CAST(CAST($p1 AS Nullable(STRING)) AS Nullable(JSON))",
		"SELECT CAST(json_array(id, name, amt, score, raw, meta, attrs, doc) AS STRING) FROM t ORDER BY id",
		"SELECT json_value(doc, $p1), json_query(doc, $p1), json_exists(doc, $p1), json_contains(doc, doc) FROM t ORDER BY id",
		"SELECT json_set(doc, $p1, name), json_remove(doc, $p1), doc->'a', doc->>'b' FROM t ORDER BY id",
		"SELECT json_object('k', $p1, 'n', amt) FROM t ORDER BY id",
		"SELECT date_trunc('day', ts, $p1), date_part('hour', ts, $p1), date_trunc('month', d), date_part('dow', d) FROM t ORDER BY id",
		"SELECT add_months(d, $p1), time_bucket(INTERVAL '1 hour', ts, ts), span / $p1, ts + span FROM t ORDER BY id",
		"SELECT count(*), count(amt), sum(id), avg(id), sum(amt), avg(amt), sum(score), avg(score), min(name), max(u) FROM t",
		"SELECT approx_count_distinct(nid), approx_count_distinct(doc), approx_count_distinct(name), approx_percentile(score, 0.5), percentile(score, 0.9) FROM t",
		"SELECT flag, count(*) FILTER (WHERE id > 1), sum(id) FROM t GROUP BY flag ORDER BY flag",
		"SELECT lower(name), upper(name), char_length(name), byte_length(raw), trim(name), substring(name, $p1, 2) FROM t ORDER BY id",
		"SELECT id FROM t WHERE has(tags, $p1) OR has_any(tags, ARRAY['x', 'z']) ORDER BY id",
		"SELECT id, CASE WHEN score IS DISTINCT FROM NULL THEN CAST(meta AS JSON) ELSE doc END FROM t ORDER BY id",
	}
	paramSeeds := [][]byte{
		{},
		{0},
		{1, 0, 0, 0, 0, 0, 0, 0},
		{1, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f},
		[]byte("12.34"),
		[]byte("0"),
		[]byte("-0.0001"),
		[]byte("$.a"),
		[]byte("$.c[0]"),
		[]byte("UTC"),
		[]byte("Asia/Tokyo"),
		[]byte("America/New_York"),
		[]byte("2026-01-15T09:00:00Z"),
		[]byte("1 day"),
		[]byte(`{"a":1}`),
		[]byte("x"),
		[]byte(execFuzzSentinel),
	}
	for i, q := range queries {
		f.Add(q, paramSeeds[i%len(paramSeeds)], uint8(i))
	}

	_, tx := newEvalFuzzFixture(f)
	f.Fuzz(func(t *testing.T, sql string, rawParam []byte, templateIdx uint8) {
		runEvalSQL(t, tx, queries[int(templateIdx)%len(queries)], rawParam)
		runEvalSQL(t, tx, sql, rawParam)
	})
}
