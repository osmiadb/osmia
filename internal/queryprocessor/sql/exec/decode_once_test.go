package exec

import (
	"fmt"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/access/codec"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// A cross-link page scan with a lazy probe decodes an origin row that its PK
// prefix gives once. Each STRING column of a decode allocates its string, so
// each column that the wider table adds costs one allocation, and a second
// decode of the row would cost two.
func TestACrossLinkScanWithALazyProbeDecodesAnOriginRowOnce(t *testing.T) {
	const narrow, wide = 40, 400
	few, many := crossLinkScanAllocs(t, narrow), crossLinkScanAllocs(t, wide)
	for i, name := range []string{"read", "kv"} {
		if got := many[i] - few[i]; got > (wide-narrow)*3/2 {
			t.Errorf("%s: %d more STRING columns cost %v allocations, want one decode", name, wide-narrow, got)
		}
	}
}

// crossLinkScanAllocs returns the allocations of the scan of one origin row of
// width STRING columns, through a sink of reads and through a KV sink.
func crossLinkScanAllocs(t *testing.T, width int) [2]float64 {
	t.Helper()
	nstr, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	projects := catalog.NewTable(461)
	for _, c := range []catalog.Column{{Name: "id", Type: types.Of(types.Int64)}, {Name: "tier", Type: types.Of(types.String)}, {Name: "name", Type: nstr}} {
		if _, err := projects.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := projects.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	for _, col := range []catalog.ColumnID{2, 3} {
		if _, err := projects.AddIndex(col); err != nil {
			t.Fatal(err)
		}
	}
	// wide has no bitmap index, so its ties hold the table_row entries.
	wide := catalog.NewTable(462)
	if _, err := wide.AddColumn("project_id", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	if _, err := wide.AddColumn("n", types.Of(types.Int64)); err != nil {
		t.Fatal(err)
	}
	names, values := []string{"project_id", "n"}, []string{"1", "1"}
	for i := range width {
		name := fmt.Sprintf("s%d", i)
		if _, err := wide.AddColumn(name, types.Of(types.String)); err != nil {
			t.Fatal(err)
		}
		names, values = append(names, name), append(values, "'a value of more than sixteen bytes'")
	}
	if err := wide.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := wide.AddLink(catalog.Link{Name: "project", Columns: []catalog.ColumnID{1}, TargetTable: projects.ID, TargetSchema: "public", TargetName: "projects", Enforced: true}); err != nil {
		t.Fatal(err)
	}
	cat := newMultiCatalog(namedTable{"projects", projects}, namedTable{"wide", wide})
	tx := newPageTestTxn(cat)
	execSQL(t, tx, cat, "INSERT INTO projects (id, tier, name) VALUES (1, 'PRO', 'Alpha')")
	execSQL(t, tx, cat, "INSERT INTO wide ("+strings.Join(names, ", ")+") VALUES ("+strings.Join(values, ", ")+")")

	parsed, perr := syntax.ParseCanonical("SELECT * FROM wide AS w WHERE w.project.tier = 'PRO' ORDER BY w.project.name DESC")
	if perr != nil {
		t.Fatal(perr)
	}
	bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{})
	if err != nil {
		t.Fatal(err)
	}
	p := plan.Build(bound.Statement)
	scan := plan.Scans(p)[0]
	if scan.Bitmap == nil || scan.Bitmap.CrossLinkOrder == nil {
		t.Fatalf("the plan has no cross-link order: %+v", scan)
	}
	var allocs [2]float64
	for i, read := range []func(r *run, env *bind.Env) (int, error){
		func(r *run, env *bind.Env) (n int, err error) {
			err = r.scanner.scan(scan, env, nil, func(codec.Row, int) (bool, error) { n++; return true, nil })
			return n, err
		},
		func(r *run, env *bind.Env) (n int, err error) {
			err = r.scanner.scanKVWhere(scan, opt.None[bind.EvalExpr](), codec.Every(), env, func(codec.KVRow, int) (bool, error) { n++; return true, nil })
			return n, err
		},
	} {
		allocs[i] = testing.AllocsPerRun(5, func() {
			acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
			r, env := newRun(Transactional(tx), tx, acct, p, nil, &pageTestLeader{})
			defer func() { _ = r.cursors.close() }()
			if n, err := read(r, env); err != nil || n != 1 {
				t.Fatalf("scan = %d rows, %v, want 1 row", n, err)
			}
		})
	}
	return allocs
}
