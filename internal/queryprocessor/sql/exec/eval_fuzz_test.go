package exec

import (
	"encoding/binary"
	"errors"
	"math"
	"strings"
	"testing"
	"uuid"

	"google.golang.org/genproto/googleapis/type/date"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	osmiav1 "github.com/osmiadb/osmia/internal/gen/osmia/v1"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/decimal"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/wirevalue"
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
	at := codec.Table{TableRef: catalog.TableRef{Def: tbl}}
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

func fuzzWireValue(data []byte, t types.Type) *osmiav1.Value {
	t = t.NonNull()
	switch t.Kind() {
	case types.Bool:
		var b bool
		if len(data) > 0 {
			b = data[0]&1 == 1
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_BoolValue{BoolValue: b}}
	case types.Int64:
		var buf [8]byte
		copy(buf[:], data)
		return &osmiav1.Value{Kind: &osmiav1.Value_Int64Value{Int64Value: int64(binary.LittleEndian.Uint64(buf[:]))}}
	case types.Uint64:
		var buf [8]byte
		copy(buf[:], data)
		return &osmiav1.Value{Kind: &osmiav1.Value_Uint64Value{Uint64Value: binary.LittleEndian.Uint64(buf[:])}}
	case types.Float64:
		var buf [8]byte
		copy(buf[:], data)
		return &osmiav1.Value{Kind: &osmiav1.Value_Float64Value{Float64Value: math.Float64frombits(binary.LittleEndian.Uint64(buf[:]))}}
	case types.Decimal:
		return &osmiav1.Value{Kind: &osmiav1.Value_DecimalValue{DecimalValue: string(data)}}
	case types.String:
		return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: string(data)}}
	case types.Bytes:
		return &osmiav1.Value{Kind: &osmiav1.Value_BytesValue{BytesValue: data}}
	case types.UUID:
		if len(data) >= 16 && data[0]&1 == 0 {
			var u uuid.UUID
			copy(u[:], data[:16])
			return &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: u.String()}}
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_UuidValue{UuidValue: string(data)}}
	case types.Timestamp:
		if ts, err := timeval.ParseTimestamp(string(data)); err == nil {
			sec, nsec := ts.Unix()
			return &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{Seconds: sec, Nanos: nsec}}}
		}
		var secBuf [8]byte
		var nsecBuf [4]byte
		copy(secBuf[:], data)
		if len(data) > 8 {
			copy(nsecBuf[:], data[8:])
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_TimestampValue{TimestampValue: &timestamppb.Timestamp{
			Seconds: int64(binary.LittleEndian.Uint64(secBuf[:])),
			Nanos:   int32(binary.LittleEndian.Uint32(nsecBuf[:])),
		}}}
	case types.Date:
		if d, err := timeval.ParseDate(string(data)); err == nil {
			y, m, day := d.Civil()
			return &osmiav1.Value{Kind: &osmiav1.Value_DateValue{DateValue: &date.Date{Year: int32(y), Month: int32(m), Day: int32(day)}}}
		}
		var buf [4]byte
		copy(buf[:], data)
		return &osmiav1.Value{Kind: &osmiav1.Value_DateValue{DateValue: &date.Date{
			Year:  int32(binary.LittleEndian.Uint16(buf[:2])),
			Month: int32(buf[2]),
			Day:   int32(buf[3]),
		}}}
	case types.Interval:
		if iv, err := timeval.ParseInterval(string(data)); err == nil {
			micros := iv.Micros()
			return &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: &durationpb.Duration{
				Seconds: micros / 1e6,
				Nanos:   int32(micros%1e6) * 1000,
			}}}
		}
		var secBuf [8]byte
		var nsecBuf [4]byte
		copy(secBuf[:], data)
		if len(data) > 8 {
			copy(nsecBuf[:], data[8:])
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_IntervalValue{IntervalValue: &durationpb.Duration{
			Seconds: int64(binary.LittleEndian.Uint64(secBuf[:])),
			Nanos:   int32(binary.LittleEndian.Uint32(nsecBuf[:])),
		}}}
	case types.JSON:
		return &osmiav1.Value{Kind: &osmiav1.Value_JsonValue{JsonValue: string(data)}}
	case types.Nominal:
		if base, ok := t.BaseType(); ok {
			return fuzzWireValue(data, base)
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_StringValue{StringValue: string(data)}}
	case types.Array:
		return &osmiav1.Value{Kind: &osmiav1.Value_ArrayValue{ArrayValue: &osmiav1.ArrayValue{
			Values: []*osmiav1.Value{fuzzWireValue(data, t.Elem())},
		}}}
	case types.Struct:
		fields := make([]*osmiav1.Value, len(t.Fields()))
		for i, f := range t.Fields() {
			fields[i] = fuzzWireValue(data, f.Type)
		}
		return &osmiav1.Value{Kind: &osmiav1.Value_StructValue{StructValue: &osmiav1.StructValue{Fields: fields}}}
	case types.Map:
		return &osmiav1.Value{Kind: &osmiav1.Value_MapValue{MapValue: &osmiav1.MapValue{
			Entries: []*osmiav1.MapEntry{{
				Key:   fuzzWireValue(data, t.Key()),
				Value: fuzzWireValue(data, t.Value()),
			}},
		}}}
	}
	return &osmiav1.Value{Kind: &osmiav1.Value_Null{Null: structpb.NullValue_NULL_VALUE}}
}

func decodeFuzzParam(data []byte, entry bind.ParamEntry, sendNull bool) (types.Value, bool, error) {
	if len(data) == 0 && !entry.Required {
		return types.Null(), true, nil
	}
	var wv *osmiav1.Value
	if sendNull {
		wv = &osmiav1.Value{Kind: &osmiav1.Value_Null{Null: structpb.NullValue_NULL_VALUE}}
	} else {
		wv = fuzzWireValue(data, entry.Type)
	}
	v, err := wirevalue.DecodeTyped(wv, entry.Type)
	if err != nil {
		return types.Value{}, false, err
	}
	return v, false, nil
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

func runEvalSQL(t *testing.T, tx *pageTestTxn, sql string, rawParam []byte, nullMask uint8) (int, string, error) {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		err := perr.DBError()
		checkEvalErr(t, "parse", err)
		return 0, "parse", err
	}
	c := bind.Catalog{Uses: tx.cat, Reads: tx.cat}
	bound, err := bind.Bind(parsed, c, bind.Request{Query: true, ReadOnly: true})
	if err != nil {
		checkEvalErr(t, "bind", err)
		return 0, "bind", err
	}
	vals := make([]types.Value, len(bound.Params))
	for i, entry := range bound.Params {
		sendNull := nullMask&(1<<(i%8)) != 0
		v, omitted, derr := decodeFuzzParam(rawParam, entry, sendNull)
		if derr != nil {
			checkEvalErr(t, "wiredecode", derr)
			return 0, "wiredecode", derr
		}
		if omitted {
			if entry.Required {
				return 0, "omitted_required", nil
			}
			vals[i] = types.Null()
			continue
		}
		if v.IsNull() && entry.Exact && !entry.Type.Nullable() {
			return 0, "null_non_null", nil
		}
		vals[i] = v
	}
	omitted, merr := bind.MaskOf(bound.Optionals, bound.Params, func(int) bool { return false })
	if merr != nil {
		checkEvalErr(t, "mask", merr)
		return 0, "mask", merr
	}
	p := plan.Build(bound.Statement)
	acct := newMemAcct(t, nil)
	var cols []Column
	rowCount := 0
	sink := &sinkRows{
		onRow: func(_ int, row []types.Value) error {
			if len(row) != len(cols) {
				t.Fatalf("query %q row width = %d, want %d", sql, len(row), len(cols))
			}
			for i, cell := range row {
				enc := wirevalue.Encode(cell, cols[i].Type)
				if enc == nil {
					t.Fatalf("query %q col %d (%s): wirevalue.Encode returned nil", sql, i, cols[i].Name)
				}
				if _, derr := wirevalue.DecodeTyped(enc, cols[i].Type); derr != nil {
					t.Fatalf("query %q col %d (%s): wirevalue.DecodeTyped(Encode(...)) failed: %v", sql, i, cols[i].Name, derr)
				}
			}
			rowCount++
			return nil
		},
	}
	_, err = StreamPage(Transactional(tx), acct, p, &bind.ParamValues{Values: vals, Omitted: omitted}, &pageTestLeader{}, PageRequest{}, &captureCols{sink: sink, cols: &cols})
	if err != nil {
		checkEvalErr(t, "exec("+sql+")", err)
		return rowCount, "exec", err
	}
	return rowCount, "", nil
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

type evalFuzzTemplate struct {
	sql  string
	seed []byte
}

func evalFuzzTemplates() []evalFuzzTemplate {
	return []evalFuzzTemplate{
		{
			sql:  "SELECT id + $p1, id - $p1, id * $p1, id / $p1, id % $p1, -CAST($p1 AS INT64) FROM t ORDER BY id",
			seed: []byte{2, 0, 0, 0, 0, 0, 0, 0},
		},
		{
			sql:  "SELECT amt + CAST($p1 AS Nullable(DECIMAL(18, 4))), amt / CAST($p1 AS Nullable(DECIMAL(18, 4))), CAST(amt AS Nullable(STRING)), CAST(amt AS Nullable(FLOAT64)) FROM t ORDER BY id",
			seed: []byte("12.34"),
		},
		{
			sql:  "SELECT score + $p1, score / $p1, CAST(score AS Nullable(DECIMAL(18, 4))), CAST(score AS Nullable(STRING)) FROM t ORDER BY id",
			seed: []byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x40},
		},
		{
			sql:  "SELECT CAST($p1 AS Nullable(INT64)), CAST($p2 AS Nullable(DECIMAL(10, 2))), CAST(CAST($p3 AS Nullable(STRING)) AS Nullable(JSON))",
			seed: []byte("12.34"),
		},
		{
			sql:  "SELECT CAST(json_array(id, name, amt, score, raw, meta, attrs, doc) AS STRING) FROM t ORDER BY id",
			seed: []byte("x"),
		},
		{
			sql:  "SELECT json_value(doc, $p1), json_query(doc, $p1), json_exists(doc, $p1), json_contains(doc, doc) FROM t ORDER BY id",
			seed: []byte("$.a"),
		},
		{
			sql:  "SELECT json_set(doc, $p1, name), json_remove(doc, $p1), doc->'a', doc->>'b' FROM t ORDER BY id",
			seed: []byte("$.a"),
		},
		{
			sql:  "SELECT json_object('k', CAST($p1 AS Nullable(STRING)), 'n', amt) FROM t ORDER BY id",
			seed: []byte("hello"),
		},
		{
			sql:  "SELECT date_trunc('day', ts, $p1), date_part('hour', ts, $p1), date_trunc('month', d), date_part('dow', d) FROM t ORDER BY id",
			seed: []byte("UTC"),
		},
		{
			sql:  "SELECT add_months(d, $p1), time_bucket(INTERVAL '1 hour', ts, ts), span / $p1, ts + span FROM t ORDER BY id",
			seed: []byte{2, 0, 0, 0, 0, 0, 0, 0},
		},
		{
			sql:  "SELECT count(*), count(amt), sum(id), avg(id), sum(amt), avg(amt), sum(score), avg(score), min(name), max(u) FROM t",
			seed: []byte("x"),
		},
		{
			sql:  "SELECT approx_count_distinct(nid), approx_count_distinct(doc), approx_count_distinct(name), approx_percentile(score, 0.5), percentile(score, 0.9) FROM t",
			seed: []byte("x"),
		},
		{
			sql:  "SELECT flag, count(*) FILTER (WHERE id > 1), sum(id) FROM t GROUP BY flag ORDER BY flag",
			seed: []byte("x"),
		},
		{
			sql:  "SELECT lower(name), upper(name), char_length(name), byte_length(raw), trim(name), substring(name, $p1, 2) FROM t ORDER BY id",
			seed: []byte{1, 0, 0, 0, 0, 0, 0, 0},
		},
		{
			sql:  "SELECT id FROM t WHERE has(tags, $p1) OR has_any(tags, ARRAY['x', 'z']) ORDER BY id",
			seed: []byte("x"),
		},
		{
			sql:  "SELECT id, CASE WHEN score IS DISTINCT FROM NULL THEN CAST(meta AS JSON) ELSE doc END FROM t ORDER BY id",
			seed: []byte("x"),
		},
	}
}

func TestEvalFuzzTemplatesBindAndRun(t *testing.T) {
	_, tx := newEvalFuzzFixture(t)
	for i, tpl := range evalFuzzTemplates() {
		rows, stage, err := runEvalSQL(t, tx, tpl.sql, tpl.seed, 0)
		if stage != "" || err != nil {
			t.Errorf("template %d (%q) failed at %s: %v", i, tpl.sql, stage, err)
			continue
		}
		if rows == 0 {
			t.Errorf("template %d (%q) returned 0 rows", i, tpl.sql)
		}
	}
}

func FuzzEvalParameterizedQueries(f *testing.F) {
	templates := evalFuzzTemplates()
	paramSeeds := [][]byte{
		{},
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
	for i, tpl := range templates {
		f.Add(tpl.sql, tpl.seed, uint8(i), uint8(0))
		f.Add(tpl.sql, paramSeeds[i%len(paramSeeds)], uint8(i), uint8(1))
	}

	_, tx := newEvalFuzzFixture(f)
	f.Fuzz(func(t *testing.T, sql string, rawParam []byte, templateIdx uint8, nullMask uint8) {
		_, _, _ = runEvalSQL(t, tx, templates[int(templateIdx)%len(templates)].sql, rawParam, nullMask)
		_, _, _ = runEvalSQL(t, tx, sql, rawParam, nullMask)
	})
}
