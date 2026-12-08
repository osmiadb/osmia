package bind

import (
	"errors"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/timeval"
)

// nominalTable builds a catalog table containing nominal columns for all 11
// ordered built-in scalar base types, plus a second distinct nominal type for
// INT64 and UUID and plain base columns to test cross-type isolation.
func nominalTable(t *testing.T) *catalog.Table {
	t.Helper()
	dec10, err := types.DecimalOf(10, 2)
	if err != nil {
		t.Fatal(err)
	}
	zTokyo, err := timeval.LoadZone("Asia/Tokyo")
	if err != nil {
		t.Fatal(err)
	}
	tsTokyo := types.TimestampIn(zTokyo)
	nom := func(id uint64, name string, base types.Type) types.Type {
		return types.NominalOf(types.NominalTarget{ID: id, Schema: "public", Name: name}, base)
	}
	nBool := nom(101, "flag", types.Of(types.Bool))
	nInt := nom(102, "order_id", types.Of(types.Int64))
	nInt2 := nom(103, "user_id", types.Of(types.Int64))
	nUint := nom(104, "seq_no", types.Of(types.Uint64))
	nFloat := nom(105, "score", types.Of(types.Float64))
	nDec := nom(106, "amount", dec10)
	nStr := nom(107, "email", types.Of(types.String))
	nBytes := nom(108, "token", types.Of(types.Bytes))
	nUUID := nom(109, "acct_id", types.Of(types.UUID))
	nUUID2 := nom(110, "org_id", types.Of(types.UUID))
	nTs := nom(111, "created_at", tsTokyo)
	nDate := nom(112, "birth_date", types.Of(types.Date))
	nIv := nom(113, "ttl", types.Of(types.Interval))

	nullInt, err := types.NullableOf(nInt)
	if err != nil {
		t.Fatal(err)
	}
	nullStr, err := types.NullableOf(nStr)
	if err != nil {
		t.Fatal(err)
	}
	nullPlain, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}

	tbl := catalog.NewTable(20)
	for _, c := range []catalog.Column{
		{Name: "id", Type: nInt},
		{Name: "uid", Type: nInt2},
		{Name: "nid", Type: nullInt},
		{Name: "raw_i", Type: types.Of(types.Int64)},
		{Name: "n_raw_i", Type: nullPlain},
		{Name: "fl", Type: nBool},
		{Name: "uq", Type: nUint},
		{Name: "sc", Type: nFloat},
		{Name: "am", Type: nDec},
		{Name: "em", Type: nStr},
		{Name: "nem", Type: nullStr},
		{Name: "raw_s", Type: types.Of(types.String)},
		{Name: "tk", Type: nBytes},
		{Name: "ac", Type: nUUID},
		{Name: "og", Type: nUUID2},
		{Name: "raw_u", Type: types.Of(types.UUID)},
		{Name: "ts", Type: nTs},
		{Name: "raw_ts", Type: tsTokyo},
		{Name: "bd", Type: nDate},
		{Name: "tl", Type: nIv},
	} {
		if _, err := tbl.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	return tbl
}

// Nominal columns allow comparisons, assignments, base-valid literals,
// parameters, uuidv7/uuidv4 (for UUID base), NOW (for TIMESTAMP base),
// last_insert_value, MIN/MAX, and TIMESTAMP nominal +/- INTERVAL.
func TestNominalExpressionRulesAccepted(t *testing.T) {
	var reads int
	cat := oneTable{t: nominalTable(t), reads: &reads}

	for _, c := range []struct {
		sql      string
		wantType string // if non-empty, check first SELECT item type
		wantPar  string // if non-empty, check first inferred param type
	}{
		// Same nominal type comparisons and literals for all 11 base types.
		{"SELECT id FROM t WHERE id = id", "public.order_id", ""},
		{"SELECT id FROM t WHERE id = 42 AND id > -5", "public.order_id", ""},
		{"SELECT fl FROM t WHERE fl = TRUE", "public.flag", ""},
		{"SELECT uq FROM t WHERE uq = 7", "public.seq_no", ""},
		{"SELECT sc FROM t WHERE sc = 1.5", "public.score", ""},
		{"SELECT am FROM t WHERE am = 12.34", "public.amount", ""},
		{"SELECT em FROM t WHERE em = 'a@b.com'", "public.email", ""},
		{"SELECT tk FROM t WHERE tk = X'deadbeef'", "public.token", ""},
		{"SELECT ac FROM t WHERE ac = UUID '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", "public.acct_id", ""},
		{"SELECT ac FROM t WHERE ac = '0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091'", "public.acct_id", ""},
		{"SELECT ts FROM t WHERE ts = TIMESTAMP '2026-01-15T09:00:00'", "public.created_at", ""},
		{"SELECT ts FROM t WHERE ts = '2026-01-15T09:00:00'", "public.created_at", ""},
		{"SELECT bd FROM t WHERE bd = DATE '2026-01-15'", "public.birth_date", ""},
		{"SELECT bd FROM t WHERE bd = '2026-01-15'", "public.birth_date", ""},
		{"SELECT tl FROM t WHERE tl = INTERVAL '1 hour'", "public.ttl", ""},
		{"SELECT tl FROM t WHERE tl = '1 hour'", "public.ttl", ""},

		// Parameters infer nominal types.
		{"SELECT id FROM t WHERE id = ?", "public.order_id", "Nullable(public.order_id)"},
		{"SELECT ac FROM t WHERE ? = ac", "public.acct_id", "Nullable(public.acct_id)"},
		{"SELECT ts FROM t WHERE ts > ?", "public.created_at", "Nullable(public.created_at)"},
		{"INSERT INTO t (id, em, ac, ts) VALUES (?, ?, ?, ?)", "", "Nullable(public.order_id)"},

		// uuidv7()/uuidv4() adopt UUID-based nominal types; NOW() adopts TIMESTAMP-based nominal types.
		{"SELECT ac FROM t WHERE ac = uuidv7() OR ac = uuidv4()", "public.acct_id", ""},
		{"SELECT COALESCE(ac, uuidv7()) AS v FROM t", "public.acct_id", ""},
		{"SELECT ac FROM t UNION SELECT uuidv7()", "public.acct_id", ""},
		{"SELECT uuidv7() AS ac UNION SELECT ac FROM t", "public.acct_id", ""},
		{"INSERT INTO t (id, ac, ts) VALUES (1, uuidv7(), NOW())", "", ""},
		{"SELECT ts FROM t WHERE ts <= NOW()", "public.created_at", ""},
		{"SELECT COALESCE(ts, NOW()) AS v FROM t", "public.created_at", ""},
		{"SELECT ts FROM t UNION SELECT NOW()", "public.created_at", ""},
		{"SELECT NOW() AS ts UNION SELECT ts FROM t", "public.created_at", ""},

		// MIN and MAX preserve nominal type (wrapped in Nullable).
		{"SELECT MIN(id) AS v FROM t", "Nullable(public.order_id)", ""},
		{"SELECT MAX(em) AS v FROM t", "Nullable(public.email)", ""},
		{"SELECT MIN(ts) AS v FROM t", "Nullable(public.created_at)", ""},

		// TIMESTAMP nominal +/- INTERVAL returns the same TIMESTAMP nominal type.
		{"SELECT ts + INTERVAL '1 hour' AS v FROM t", "public.created_at", ""},
		{"SELECT ts - INTERVAL '30 minutes' AS v FROM t", "public.created_at", ""},
		{"SELECT ts + ? AS v FROM t", "Nullable(public.created_at)", "Nullable(INTERVAL)"},
		{"SELECT ts - ? AS v FROM t", "Nullable(public.created_at)", "Nullable(INTERVAL)"},

		// CASE, COALESCE, NULLIF, ARRAY[], IN with nominal values and base literals.
		{"SELECT COALESCE(nid, 99) AS v FROM t", "public.order_id", ""},
		{"SELECT CASE WHEN fl = TRUE THEN id ELSE 0 END AS v FROM t", "public.order_id", ""},
		{"SELECT ARRAY[id, 1, 2] AS v FROM t", "Array(public.order_id)", ""},
		{"SELECT id FROM t WHERE id IN (1, 2, ?)", "public.order_id", "Nullable(public.order_id)"},
	} {
		b, err := bindInBound(t, c.sql, cat, cat)
		if err != nil {
			t.Errorf("bind %q: %v", c.sql, err)
			continue
		}
		if c.wantType != "" {
			sel := b.Statement.(*Select)
			if got := sel.Columns[0].Type.String(); got != c.wantType {
				t.Errorf("bind %q: col 0 type = %s, want %s", c.sql, got, c.wantType)
			}
		}
		if c.wantPar != "" {
			if len(b.Params) == 0 || b.Params[0].Type.String() != c.wantPar {
				t.Errorf("bind %q: param 0 = %+v, want %s", c.sql, b.Params, c.wantPar)
			}
		}
	}

	// last_insert_value on a nominal column preserves the nominal type.
	tbl := nominalTable(t)
	tbl.Columns[0].AutoIncrement = true
	catAuto := oneTable{t: tbl, reads: &reads}
	b, err := bindInBound(t, "SELECT last_insert_value(t.id) AS v", catAuto, catAuto)
	if err != nil {
		t.Fatalf("bind last_insert_value(t.id): %v", err)
	}
	if got := b.Statement.(*Select).Columns[0].Type.String(); got != "public.order_id" {
		t.Errorf("last_insert_value(t.id) type = %s, want public.order_id", got)
	}
}

// Cross-nominal comparisons/assignments, nominal-vs-base operations without
// CAST, and base-specific arithmetic/functions are rejected with TYPE_MISMATCH.
func TestNominalExpressionRulesRejected(t *testing.T) {
	var reads int
	cat := oneTable{t: nominalTable(t), reads: &reads}

	for _, sql := range []string{
		// Distinct nominal types with same base type.
		"SELECT id FROM t WHERE id = uid",
		"SELECT ac FROM t WHERE ac = og",
		"UPDATE t SET id = uid",
		"UPDATE t SET ac = og",
		"SELECT id FROM t UNION SELECT uid FROM t",
		"SELECT COALESCE(id, uid) FROM t",
		"SELECT ARRAY[id, uid] FROM t",

		// Nominal vs underlying base type without CAST.
		"SELECT id FROM t WHERE id = raw_i",
		"SELECT em FROM t WHERE em = raw_s",
		"SELECT ac FROM t WHERE ac = raw_u",
		"SELECT ts FROM t WHERE ts = raw_ts",
		"UPDATE t SET id = raw_i",
		"UPDATE t SET raw_i = id",
		"SELECT id FROM t UNION SELECT raw_i FROM t",

		// Generator functions on wrong nominal base type.
		"SELECT id FROM t WHERE id = uuidv7()",
		"SELECT id FROM t WHERE id = NOW()",
		"SELECT bd FROM t WHERE bd = NOW()",
		"UPDATE t SET id = uuidv7()",

		// Arithmetic, unary negation, string concat, LIKE, and base functions rejected on nominal.
		"SELECT id + 1 FROM t",
		"SELECT id + id FROM t",
		"SELECT -id FROM t",
		"SELECT sc * 2.0 FROM t",
		"SELECT am + 1.00 FROM t",
		"SELECT ts - ts FROM t",
		"SELECT ts + tl FROM t",
		"SELECT bd + INTERVAL '1 day' FROM t",
		"SELECT bd - bd FROM t",
		"SELECT tl * 2 FROM t",
		"SELECT tl + tl FROM t",
		"SELECT em || 'x' FROM t",
		"SELECT tk || X'00' FROM t",
		"SELECT em LIKE 'a%' FROM t",
		"SELECT lower(em) FROM t",
		"SELECT abs(id) FROM t",
		"SELECT sum(id) FROM t",
		"SELECT avg(id) FROM t",
		"SELECT date_trunc('day', ts) FROM t",
		"SELECT NOT fl FROM t",
		"SELECT id FROM t WHERE fl",
	} {
		if _, err := bindInBound(t, sql, cat, cat); reasonOf(err) != reasons.TypeMismatch {
			t.Errorf("bind %q: got %v, want TYPE_MISMATCH", sql, err)
		}
	}
}

// non_null strips Nullable from any Nullable type (including nominal and
// Struct), rejects non-Nullable inputs and bare NULL with TYPE_MISMATCH, and
// fails with NOT_NULL_VIOLATION carrying no table or column metadata on NULL.
func TestNonNullBindAndEval(t *testing.T) {
	var reads int
	cat := oneTable{t: nominalTable(t), reads: &reads}

	// Accepted: Nullable(nominal), Nullable(plain), Nullable(Struct).
	for _, c := range []struct {
		sql      string
		wantType string
	}{
		{"SELECT non_null(nid) AS v FROM t", "public.order_id"},
		{"SELECT non_null(nem) AS v FROM t", "public.email"},
		{"SELECT non_null(n_raw_i) AS v FROM t", "INT64"},
		{"SELECT non_null(CAST(? AS Nullable(Struct(a INT64)))) AS v", "Struct(a INT64)"},
	} {
		s, err := bindIn(t, c.sql, cat, cat)
		if err != nil {
			t.Fatalf("bind %q: %v", c.sql, err)
		}
		if got := s.(*Select).Columns[0].Type.String(); got != c.wantType {
			t.Errorf("bind %q: type = %s, want %s", c.sql, got, c.wantType)
		}
	}

	// Rejected: non-Nullable expressions, Array, bare NULL, bare ?.
	for _, sql := range []string{
		"SELECT non_null(id) FROM t",
		"SELECT non_null(raw_i) FROM t",
		"SELECT non_null(1)",
		"SELECT non_null(NULL)",
		"SELECT non_null(ARRAY[1])",
		"SELECT non_null(?)",
	} {
		if _, err := bindIn(t, sql, cat, cat); reasonOf(err) != reasons.TypeMismatch {
			t.Errorf("bind %q: got %v, want TYPE_MISMATCH", sql, err)
		}
	}

	// Runtime evaluation: non-NULL passes through; NULL fails with NOT_NULL_VIOLATION and no table/column metadata.
	s, err := bindIn(t, "SELECT non_null(CAST(? AS Nullable(INT64))) AS v", cat, cat)
	if err != nil {
		t.Fatal(err)
	}
	expr := s.(*Select).Items[0]
	v, err := expr.Eval(nil, &Env{Params: []types.Value{types.Int64Value(7)}, Work: unlimited{}})
	if err != nil || v.IsNull() || v.AsInt64() != 7 {
		t.Fatalf("non_null(7) = (%v, %v), want (7, nil)", v, err)
	}
	_, err = expr.Eval(nil, &Env{Params: []types.Value{types.Null()}, Work: unlimited{}})
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.NotNullViolation {
		t.Fatalf("non_null(NULL) = %v, want NOT_NULL_VIOLATION", err)
	}
	if details := e.Wire("t").Details(); len(details) > 0 {
		d, uerr := connectproto.UnmarshalErrorDetail(details[0])
		if uerr != nil {
			t.Fatal(uerr)
		}
		md := d.(*errdetails.ErrorInfo).GetMetadata()
		if _, hasTable := md["table"]; hasTable {
			t.Errorf("non_null NOT_NULL_VIOLATION unexpectedly has table metadata: %v", md)
		}
		if _, hasCol := md["column"]; hasCol {
			t.Errorf("non_null NOT_NULL_VIOLATION unexpectedly has column metadata: %v", md)
		}
	}
}

// Nominal TENANT KEY columns (based on STRING, INT64, UINT64, or UUID) fill
// automatically from the transaction tenant ID on INSERT when omitted, keep
// their nominal type, and reject incompatible tenant IDs with TENANT_MISMATCH.
func TestNominalTenantKeyDMLBinding(t *testing.T) {
	for _, tc := range []struct {
		name     string
		base     types.Type
		goodTen  string
		badTen   string
		wantKind types.Kind
	}{
		{"string", types.Of(types.String), "acme", "", types.String},
		{"int64", types.Of(types.Int64), "42", "not-an-int", types.Int64},
		{"uint64", types.Of(types.Uint64), "42", "-1", types.Uint64},
		{"uuid", types.Of(types.UUID), "0193a4b2-7c1e-7d3f-9a2b-4c5d6e7f8091", "not-a-uuid", types.UUID},
	} {
		nomType := types.NominalOf(types.NominalTarget{ID: 200, Schema: "public", Name: "tenant_" + tc.name}, tc.base)
		tbl := catalog.NewTable(30)
		if _, err := tbl.AddColumn("tid", nomType); err != nil {
			t.Fatal(err)
		}
		if _, err := tbl.AddColumn("id", types.Of(types.Int64)); err != nil {
			t.Fatal(err)
		}
		tbl.TenantColumn = 1
		if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
			t.Fatal(err)
		}
		var reads int
		cat := oneTable{t: tbl, reads: &reads}
		goodTn, err := tenant.Of(types.StringValue(tc.goodTen), "")
		if err != nil {
			t.Fatal(err)
		}

		// Omitted nominal TENANT KEY column in INSERT ... VALUES and INSERT ... SELECT auto-fills with nominal type.
		for _, sql := range []string{
			"INSERT INTO t (id) VALUES (?)",
			"INSERT INTO t (id) SELECT 1",
		} {
			parsed, perr := syntax.Parse(sql)
			if perr != nil {
				t.Fatalf("parse %q: %v", sql, perr)
			}
			b, err := Bind(parsed, Catalog{Uses: cat, Reads: cat}, Request{Tenant: goodTn})
			if err != nil {
				t.Errorf("%s %q: %v", tc.name, sql, err)
				continue
			}
			ins := b.Statement.(*Insert)
			if len(ins.Targets) != 2 || ins.Targets[1] != 0 {
				t.Errorf("%s %q: targets = %v, want [1, 0]", tc.name, sql, ins.Targets)
				continue
			}
			filled := ins.Tenant
			if filled == nil {
				t.Errorf("%s %q: ins.Tenant is nil", tc.name, sql)
				continue
			}
			if !filled.Type().Equal(nomType) {
				t.Errorf("%s %q: filled tenant expr type = %s, want %s", tc.name, sql, filled.Type(), nomType)
			}
			v, evalErr := filled.Eval(nil, &Env{Work: unlimited{}})
			if evalErr != nil || v.Kind() != tc.wantKind {
				t.Errorf("%s %q: filled tenant val = (%v, %v), want kind %s", tc.name, sql, v, evalErr, tc.wantKind)
			}
		}

		// Explicit nominal TENANT KEY parameter infers Nullable(nominal).
		parsed, perr := syntax.Parse("INSERT INTO t (tid, id) VALUES (?, 1)")
		if perr != nil {
			t.Fatal(perr)
		}
		b, err := Bind(parsed, Catalog{Uses: cat, Reads: cat}, Request{Tenant: goodTn})
		if err != nil {
			t.Errorf("%s explicit tid: %v", tc.name, err)
		} else if len(b.Params) != 1 || b.Params[0].Type.String() != "Nullable("+nomType.String()+")" {
			t.Errorf("%s explicit tid param = %+v, want Nullable(%s)", tc.name, b.Params, nomType)
		}

		// Incompatible transaction tenant ID fails with TENANT_MISMATCH.
		if tc.badTen != "" {
			badTn, err := tenant.Of(types.StringValue(tc.badTen), "")
			if err != nil {
				t.Fatal(err)
			}
			parsed, perr := syntax.Parse("INSERT INTO t (id) VALUES (1)")
			if perr != nil {
				t.Fatal(perr)
			}
			if _, err := Bind(parsed, Catalog{Uses: cat, Reads: cat}, Request{Tenant: badTn}); reasonOf(err) != reasons.TenantMismatch {
				t.Errorf("%s bad tenant %q: got %v, want TENANT_MISMATCH", tc.name, tc.badTen, err)
			}
		}
	}
}
