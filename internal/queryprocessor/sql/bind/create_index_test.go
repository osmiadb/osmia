package bind

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	"connectrpc.com/connect/v2/connectproto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
)

// TestCreateTableInlineIndexes checks inline INDEX (<column>) binding and
// rejection rules inside CREATE TABLE.
func TestCreateTableInlineIndexes(t *testing.T) {
	parent := items(t)
	cat := Catalog{
		Uses:     oneTable{t: parent, reads: new(int)},
		Reads:    oneTable{t: parent, reads: new(int)},
		Snapshot: oneTable{t: parent, reads: new(int)},
	}
	bindSQL := func(sql string) (Statement, error) {
		p, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", sql, perr)
		}
		b, err := Bind(p, cat, Request{})
		return b.Statement, err
	}

	// Valid: scalar, Nullable, Array(STRING), generated column, and 2nd+ column of composite PK.
	st, err := bindSQL(`CREATE TABLE orders (
		a INT64,
		b STRING,
		status Nullable(STRING),
		tags Array(STRING),
		g STRING AS (lower(b)) STORED,
		PRIMARY KEY (a, b),
		INDEX (a),
		INDEX (b),
		INDEX (status),
		INDEX (tags),
		INDEX (g)
	)`)
	if err != nil {
		t.Fatalf("bind valid CREATE TABLE with inline indexes: %v", err)
	}
	ct := st.(*CreateTable)
	if len(ct.Def.Indexes) != 5 {
		t.Fatalf("len(Indexes) = %d, want 5", len(ct.Def.Indexes))
	}
	for i, wantCol := range []catalog.ColumnID{1, 2, 3, 4, 5} {
		ix := ct.Def.Indexes[i]
		if ix.ID != catalog.IndexID(i+1) || ix.Column != wantCol || ix.KeyVersion != catalog.NewEntryKeyVersion {
			t.Errorf("Indexes[%d] = %+v, want ID=%d Column=%d", i, ix, i+1, wantCol)
		}
	}

	// Valid: INDEX on the LINK column leading a composite PK.
	if _, err := bindSQL(`CREATE TABLE lines (
		item_id INT64,
		line_no INT64,
		PRIMARY KEY (item_id, line_no),
		LINK item (item_id) TO t,
		INDEX (item_id),
		INDEX (line_no)
	)`); err != nil {
		t.Fatalf("bind composite PK starting with LINK and INDEX: %v", err)
	}

	// Missing column gives OBJECT_NOT_FOUND with objectType=column.
	_, err = bindSQL(`CREATE TABLE bad_missing (id INT64, PRIMARY KEY (id), INDEX (nope))`)
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.ObjectNotFound {
		t.Fatalf("missing column = %v, want OBJECT_NOT_FOUND", err)
	}
	detail, err := connectproto.UnmarshalErrorDetail(e.Wire("").Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	if got, want := detail.(*errdetails.ErrorInfo).GetMetadata(), map[string]string{"objectType": "COLUMN", "objectName": "public.bad_missing.nope"}; !maps.Equal(got, want) {
		t.Errorf("missing column metadata = %v, want %v", got, want)
	}

	// Invalid inline INDEX declarations give INVALID_REQUEST.
	for _, tc := range []struct {
		name string
		sql  string
	}{
		{"JSON column", `CREATE TABLE bad (id INT64, j JSON, PRIMARY KEY (id), INDEX (j))`},
		{"Struct column", `CREATE TABLE bad (id INT64, s Struct(a INT64), PRIMARY KEY (id), INDEX (s))`},
		{"Map column", `CREATE TABLE bad (id INT64, m Map(STRING, INT64), PRIMARY KEY (id), INDEX (m))`},
		{"Array(Struct) column", `CREATE TABLE bad (id INT64, as1 Array(Struct(a INT64)), PRIMARY KEY (id), INDEX (as1))`},
		{"Array(Map) column", `CREATE TABLE bad (id INT64, am Array(Map(STRING, INT64)), PRIMARY KEY (id), INDEX (am))`},
		{"duplicate INDEX on same column", `CREATE TABLE bad (id INT64, s STRING, PRIMARY KEY (id), INDEX (s), INDEX (s))`},
		{"sole column of single-column PRIMARY KEY", `CREATE TABLE bad (id INT64, PRIMARY KEY (id), INDEX (id))`},
	} {
		if _, err := bindSQL(tc.sql); reasonOf(err) != reasons.InvalidRequest {
			t.Errorf("%s: err = %v, want INVALID_REQUEST", tc.name, err)
		}
	}

	// Exact 64-index+unique limit: a LINK adds no index, so 64 passes and 65
	// fails with INVALID_VALUE whatever the links.
	buildLimitSQL := func(nIndexes, nUniques, nLinks int) string {
		var parts []string
		parts = append(parts, "id INT64")
		for i := range nIndexes {
			parts = append(parts, fmt.Sprintf("i%d INT64", i))
		}
		for i := range nUniques {
			parts = append(parts, fmt.Sprintf("u%d INT64", i))
		}
		for i := range nLinks {
			parts = append(parts, fmt.Sprintf("r%d INT64", i))
		}
		parts = append(parts, "PRIMARY KEY (id)")
		for i := range nIndexes {
			parts = append(parts, fmt.Sprintf("INDEX (i%d)", i))
		}
		for i := range nUniques {
			parts = append(parts, fmt.Sprintf("UNIQUE (u%d)", i))
		}
		for i := range nLinks {
			parts = append(parts, fmt.Sprintf("LINK lk%d (r%d) TO t", i, i))
		}
		return "CREATE TABLE lim (" + strings.Join(parts, ", ") + ")"
	}
	if _, err := bindSQL(buildLimitSQL(62, 2, 2)); err != nil {
		t.Fatalf("64 entry sets (62 INDEX + 2 UNIQUE, and 2 LINK) failed: %v", err)
	}
	if _, err := bindSQL(buildLimitSQL(63, 2, 2)); reasonOf(err) != reasons.InvalidValue {
		t.Errorf("65 entry sets (63 INDEX + 2 UNIQUE, and 2 LINK) = %v, want INVALID_VALUE", err)
	}
}

// TestFormOrAndFormNot verifies that bind exposes FormOr and FormNot on OR and
// NOT expressions so the planner can inspect the boolean WHERE tree.
func TestFormOrAndFormNot(t *testing.T) {
	tbl := items(t)
	cat := Catalog{
		Uses:     oneTable{t: tbl, reads: new(int)},
		Reads:    oneTable{t: tbl, reads: new(int)},
		Snapshot: oneTable{t: tbl, reads: new(int)},
	}
	p, perr := syntax.Parse("SELECT id FROM t WHERE NOT (id = 1 OR name = 'a')")
	if perr != nil {
		t.Fatal(perr)
	}
	bound, err := Bind(p, cat, Request{})
	if err != nil {
		t.Fatal(err)
	}
	w := bound.Statement.(*Select).Where
	if w.Form != FormNot || len(w.Args) != 1 {
		t.Fatalf("WHERE Form = %v (args %d), want FormNot(1)", w.Form, len(w.Args))
	}
	orExpr := w.Args[0]
	if orExpr.Form != FormOr || len(orExpr.Args) != 2 {
		t.Fatalf("NOT child Form = %v (args %d), want FormOr(2)", orExpr.Form, len(orExpr.Args))
	}
}

// The name of a constraint that CONSTRAINT gives follows the rule of the
// names of objects, does not begin with "_", and is the name of no
// constraint of the table, or else gives OBJECT_ALREADY_EXISTS with the
// type constraint and the name after the name of the table. Without
// CONSTRAINT, the constraint has the name that the DB gives.
func TestTheNameOfAConstraintIsCheckedAndUnique(t *testing.T) {
	tbl := items(t)
	if got, err := constraintName(tableDef{tbl}, nil, "_name_key", "public.t"); err != nil || got != "_name_key" {
		t.Errorf("constraintName with no name = %q, %v; want the given name", got, err)
	}
	if got, err := constraintName(tableDef{tbl}, &syntax.Ident{Name: "name_unique"}, "_name_key", "public.t"); err != nil || got != "name_unique" {
		t.Errorf("constraintName of a free name = %q, %v", got, err)
	}
	for name, want := range map[string]reasons.Error{
		"_mine":  reasons.InvalidValue,
		"Upper":  reasons.InvalidValue,
		"1digit": reasons.InvalidValue,
		"_pkey":  reasons.InvalidValue,
	} {
		if _, err := constraintName(tableDef{tbl}, &syntax.Ident{Name: name}, "_x", "public.t"); reasonOf(err) != want {
			t.Errorf("constraintName(%q) = %v, want the reason %v", name, err, want)
		}
	}
	if _, err := tbl.AddCheck("positive", catalog.Expression{SQL: "id > 0"}); err != nil {
		t.Fatal(err)
	}
	_, err := constraintName(tableDef{tbl}, &syntax.Ident{Name: "positive"}, "_x", "public.t")
	e, ok := errors.AsType[*dberr.Error](err)
	if !ok || e.Reason() != reasons.ObjectAlreadyExists {
		t.Fatalf("constraintName of the name of a constraint of the table = %v, want OBJECT_ALREADY_EXISTS", err)
	}
	m, err := connectproto.UnmarshalErrorDetail(e.Wire("").Details()[0])
	if err != nil {
		t.Fatal(err)
	}
	if got, want := m.(*errdetails.ErrorInfo).GetMetadata(), map[string]string{"objectType": "CONSTRAINT", "objectName": "public.t.positive"}; !maps.Equal(got, want) {
		t.Errorf("OBJECT_ALREADY_EXISTS of a constraint has the metadata %v, want %v", got, want)
	}
}
