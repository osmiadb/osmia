package bind

import (
	"errors"
	"math/rand/v2"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// pageShapeCatalog holds a standard table t, a table with Array(STRING) u, a
// Stream ev, and a Consumer worker on ev.
type pageShapeCatalog struct {
	byName map[string]catalog.ObjectID
	byID   map[catalog.ObjectID]catalog.Descriptor
}

func newPageShapeCatalog(t testing.TB) pageShapeCatalog {
	t.Helper()
	tags, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	u := catalog.NewTable(8)
	for _, col := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "ref", Type: types.Of(types.Int64)},
		{Name: "tags", Type: tags},
	} {
		if _, err := u.AddColumn(col.Name, col.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := u.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}

	tbl := catalog.NewTable(7)
	for _, col := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "name", Type: types.Of(types.String)},
	} {
		if _, err := tbl.AddColumn(col.Name, col.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}

	ev := catalog.NewStream(10)
	worker := &catalog.Consumer{
		ID:                   11,
		Stream:               10,
		StreamSchema:         "public",
		StreamName:           "ev",
		Start:                catalog.StartEarliest{},
		DeliveryPolicy:       catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 20, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
	}

	return pageShapeCatalog{
		byName: map[string]catalog.ObjectID{
			"t":      tbl.ID,
			"u":      u.ID,
			"ev":     ev.ID,
			"worker": worker.ID,
		},
		byID: map[catalog.ObjectID]catalog.Descriptor{
			tbl.ID:    tbl,
			u.ID:      u,
			ev.ID:     ev,
			worker.ID: worker,
		},
	}
}

func (c pageShapeCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns != catalog.PublicID {
		return catalog.NameTarget{}, false, nil
	}
	id, ok := c.byName[name]
	if !ok {
		return catalog.NameTarget{}, false, nil
	}
	return c.byID[id].Object(), true, nil
}

func (c pageShapeCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c.byID[id]
	return d, ok, nil
}

// byteCursor reads bytes from a fuzz seed, returning 0 once exhausted.
type byteCursor struct {
	b []byte
	i int
}

func (c *byteCursor) next() byte {
	if c.i >= len(c.b) {
		return 0
	}
	v := c.b[c.i]
	c.i++
	return v
}

func (c *byteCursor) pick(n int) int { return int(c.next()) % n }
func (c *byteCursor) flip() bool     { return c.next()&1 == 1 }

func ident(name string) *syntax.Ident { return &syntax.Ident{Name: name} }

func colRef(parts ...string) *syntax.ColumnRef {
	ids := make([]*syntax.Ident, len(parts))
	for i, p := range parts {
		ids[i] = ident(p)
	}
	return &syntax.ColumnRef{Parts: ids}
}

func intLit(text string) *syntax.Literal {
	return &syntax.Literal{Kind: syntax.LiteralInt, Text: syntax.NewLiteralText(text)}
}

// genPageShapeQuery builds a structurally valid *syntax.Query AST from raw
// bytes, exercising every clause and FROM source relevant to CheckPageShape.
func genPageShapeQuery(data []byte) *syntax.Query {
	r := &byteCursor{b: data}
	q := &syntax.Query{}

	// Optional WITH clause (including CTE shadowing table t).
	switch r.pick(4) {
	case 0:
		// No WITH.
	case 1:
		q.With = []*syntax.CTE{{
			Name:  ident("w"),
			Query: simpleTableQuery("t", "id"),
		}}
	case 2:
		q.With = []*syntax.CTE{{
			Name:  ident("t"),
			Query: simpleTableQuery("u", "id"),
		}}
	case 3:
		q.With = []*syntax.CTE{
			{Name: ident("w"), Query: simpleTableQuery("t", "id")},
			{Name: ident("t"), Query: simpleTableQuery("u", "id")},
		}
	}

	// Build FROM and pick the natural key column for SELECT/ORDER BY.
	var from *syntax.From
	keyCol := "id"
	hasTags := false
	switch r.pick(12) {
	case 0:
		// No FROM.
	case 1:
		from = &syntax.From{First: &syntax.TableName{Name: &syntax.ObjectName{Name: ident("t")}}}
	case 2:
		from = &syntax.From{First: &syntax.TableName{Name: &syntax.ObjectName{Schema: ident("public"), Name: ident("t")}}}
	case 3:
		from = &syntax.From{First: &syntax.TableName{Name: &syntax.ObjectName{Name: ident("u")}}}
		hasTags = true
	case 4:
		from = &syntax.From{First: &syntax.TableName{Name: &syntax.ObjectName{Schema: ident("public"), Name: ident("u")}}}
		hasTags = true
	case 5:
		from = &syntax.From{First: &syntax.TableName{Name: &syntax.ObjectName{Name: ident("ev")}}}
		keyCol = "seq"
	case 6:
		from = &syntax.From{First: &syntax.TableName{Name: &syntax.ObjectName{Name: ident("w")}}}
	case 7:
		from = &syntax.From{First: &syntax.TableName{Name: &syntax.ObjectName{Schema: ident("system"), Name: ident("tables")}}}
		keyCol = "table_name"
	case 8:
		name := ident("unnest")
		if r.flip() {
			name = &syntax.Ident{Name: "UNNEST", Quoted: true}
		}
		from = &syntax.From{First: &syntax.TableFunc{
			Name:  name,
			Args:  []syntax.Expr{&syntax.ArrayLit{Elems: []syntax.Expr{intLit("1"), intLit("2")}}},
			Alias: ident("x"),
		}}
		keyCol = "x"
	case 9:
		from = &syntax.From{First: &syntax.TableFunc{
			Name: ident("scheduled_events"),
			Args: []syntax.Expr{colRef("ev")},
		}}
		keyCol = "seq"
	case 10:
		from = &syntax.From{First: &syntax.TableFunc{
			Name: ident("dead_letters"),
			Args: []syntax.Expr{colRef("worker")},
		}}
		keyCol = "event_id"
	case 11:
		from = &syntax.From{First: &syntax.TableFunc{
			Name: ident("bogus"),
			Args: []syntax.Expr{intLit("1")},
		}}
		keyCol = "x"
	}

	// Optional trailing ", unnest(u.tags)".
	if from != nil && hasTags && r.flip() {
		from.Unnest = &syntax.TableFunc{
			Name:  ident("unnest"),
			Args:  []syntax.Expr{colRef("u", "tags")},
			Alias: ident("tag"),
		}
	}

	// Build SELECT items: plain column, deep aggregate, scalar-subquery aggregate, or mix.
	var baseExpr syntax.Expr = intLit("1")
	if from != nil {
		baseExpr = colRef(keyCol)
	}
	var items []*syntax.SelectItem
	switch r.pick(6) {
	case 0:
		items = []*syntax.SelectItem{{Expr: baseExpr, Alias: ident("k")}}
	case 1:
		items = []*syntax.SelectItem{{Star: true}}
	case 2:
		// Top-level aggregate.
		items = []*syntax.SelectItem{{Expr: &syntax.Call{Name: ident("count"), Star: true}, Alias: ident("c")}}
	case 3:
		// Deeply nested aggregate inside binary/CASE/COALESCE.
		agg := &syntax.Call{Name: ident("count"), Star: true}
		deep := &syntax.Binary{
			Op: syntax.OpAdd,
			L:  &syntax.Call{Name: ident("coalesce"), Args: []syntax.Expr{agg, intLit("0")}},
			R:  intLit("1"),
		}
		items = []*syntax.SelectItem{{Expr: deep, Alias: ident("c")}}
	case 4:
		// Scalar subquery containing an aggregate (not an aggregate of the outer query).
		sub := &syntax.Subquery{Query: &syntax.Query{
			Selects: []*syntax.Select{{
				Items: []*syntax.SelectItem{{Expr: &syntax.Call{Name: ident("count"), Star: true}}},
				From:  &syntax.From{First: &syntax.TableName{Name: &syntax.ObjectName{Name: ident("t")}}},
			}},
		}}
		items = []*syntax.SelectItem{
			{Expr: baseExpr, Alias: ident("k")},
			{Expr: sub, Alias: ident("subc")},
		}
	case 5:
		// CASE wrapping a deep aggregate.
		caseExpr := &syntax.Case{
			Whens: []*syntax.When{{
				Cond: &syntax.Literal{Kind: syntax.LiteralBool, Text: syntax.NewLiteralText("TRUE")},
				Then: &syntax.Call{Name: ident("count"), Star: true},
			}},
			Else: intLit("0"),
		}
		items = []*syntax.SelectItem{{Expr: caseExpr, Alias: ident("c")}}
	}

	sel := &syntax.Select{
		Distinct: r.flip(),
		Items:    items,
		From:     from,
	}

	// Optional GROUP BY and HAVING.
	if from != nil && r.flip() {
		sel.GroupBy = []syntax.Expr{colRef(keyCol)}
	}
	if r.flip() {
		sel.Having = &syntax.Binary{
			Op: syntax.OpGt,
			L:  &syntax.Call{Name: ident("count"), Star: true},
			R:  intLit("0"),
		}
	}

	q.Selects = []*syntax.Select{sel}

	// Optional UNION / UNION ALL.
	if r.flip() {
		q.Unions = []syntax.Union{{All: r.flip()}}
		q.Selects = append(q.Selects, &syntax.Select{
			Items: []*syntax.SelectItem{{Expr: baseExpr, Alias: ident("k")}},
			From:  from,
		})
	}

	// Optional ORDER BY (usually present to test completeness).
	if r.pick(5) != 0 {
		var orderExpr syntax.Expr = colRef("k")
		if items[0].Star {
			orderExpr = colRef(keyCol)
		} else if items[0].Alias != nil {
			orderExpr = colRef(items[0].Alias.Name)
		}
		q.OrderBy = []*syntax.OrderItem{{Expr: orderExpr, Desc: r.flip()}}
	}

	// Optional LIMIT.
	if r.flip() {
		q.Limit = intLit("5")
	}

	return q
}

func simpleTableQuery(table, col string) *syntax.Query {
	return &syntax.Query{
		Selects: []*syntax.Select{{
			Items: []*syntax.SelectItem{{Expr: colRef(col)}},
			From:  &syntax.From{First: &syntax.TableName{Name: &syntax.ObjectName{Name: ident(table)}}},
		}},
	}
}

// assertPageShapeEquivalence checks both Soundness and Completeness (IFF) of
// CheckPageShape against Bind(..., Paginated: true) on a single-tenant request.
func assertPageShapeEquivalence(t testing.TB, c pageShapeCatalog, tn tenant.Key, q *syntax.Query, label string) {
	t.Helper()
	parsed := &syntax.Parsed{Statement: q}
	cat := Catalog{Uses: c, Reads: c}
	shapeErr := CheckPageShape(q)
	_, unpagErr := Bind(parsed, cat, Request{Scope: ScopeOf(tn), Query: true, Paginated: false})
	_, pagErr := Bind(parsed, cat, Request{Scope: ScopeOf(tn), Query: true, Paginated: true})

	// Soundness: CheckPageShape(q) != nil implies Bind(q, Paginated: true) fails
	// with reasons.InvalidRequest.
	if shapeErr != nil {
		if pagErr == nil {
			t.Fatalf("%s: CheckPageShape failed (%v), but Bind(Paginated: true) succeeded", label, shapeErr)
		}
		var dbe *dberr.Error
		if !errors.As(pagErr, &dbe) || dbe.Reason() != reasons.InvalidRequest {
			t.Fatalf("%s: CheckPageShape failed (%v), but Bind(Paginated: true) failed with %v (want INVALID_REQUEST)", label, shapeErr, pagErr)
		}
	}

	// Completeness (IFF): whenever len(q.OrderBy) > 0 and single-tenant
	// unpaginated Bind succeeds, CheckPageShape and paginated Bind must agree.
	if len(q.OrderBy) > 0 && unpagErr == nil {
		if (shapeErr == nil) != (pagErr == nil) {
			t.Fatalf("%s: CheckPageShape err=%v disagrees with Bind(Paginated: true) err=%v (unpaginated Bind succeeded)", label, shapeErr, pagErr)
		}
	}
}

func TestCheckPageShapeEquivalence(t *testing.T) {
	cat := newPageShapeCatalog(t)
	tn, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}

	// Explicit SQL edge cases covering CTE shadowing, deep aggregates, scalar
	// subquery aggregates, table functions, trailing unnest, system views,
	// GROUP BY/HAVING, DISTINCT, UNION, LIMIT, and missing FROM.
	sqlCases := []struct {
		sql       string
		wantShape bool // true means CheckPageShape(q) == nil
	}{
		{"SELECT id FROM t ORDER BY id", true},
		{"SELECT id FROM public.t ORDER BY id", true},
		{"SELECT seq FROM ev ORDER BY seq", true},
		{"SELECT seq FROM scheduled_events(ev) ORDER BY seq", true},
		{"SELECT event_id FROM dead_letters(worker) ORDER BY event_id", true},
		{"WITH t AS (SELECT 1 AS id) SELECT id FROM public.t ORDER BY id", true},
		{"WITH t AS (SELECT 1 AS id) SELECT id FROM t ORDER BY id", false},
		{"WITH w AS (SELECT id FROM t) SELECT id FROM w ORDER BY id", false},
		{"WITH w AS (SELECT id FROM t) SELECT id FROM t ORDER BY id", true},
		{"SELECT id, (SELECT count(*) FROM t) AS c FROM t ORDER BY id", true},
		{"SELECT id FROM t WHERE id IN (SELECT count(*) FROM t) ORDER BY id", true},
		{"SELECT count(*) FROM t ORDER BY 1", false},
		{"SELECT coalesce(max(id), 0) + 1 AS m FROM t ORDER BY m", false},
		{"SELECT CASE WHEN TRUE THEN count(*) ELSE 0 END AS c FROM t ORDER BY c", false},
		{"SELECT x FROM unnest(ARRAY[1, 2]) AS x ORDER BY x", false},
		{"SELECT x FROM UNNEST(ARRAY[1, 2]) AS x ORDER BY x", false},
		{"SELECT tag FROM u, unnest(u.tags) AS tag ORDER BY tag", false},
		{"SELECT table_name FROM system.tables ORDER BY table_name", false},
		{"SELECT id FROM t GROUP BY id ORDER BY id", false},
		{"SELECT id FROM t GROUP BY id HAVING count(*) > 0 ORDER BY id", false},
		{"SELECT DISTINCT id FROM t ORDER BY id", false},
		{"SELECT id FROM t UNION ALL SELECT id FROM t ORDER BY id", false},
		{"SELECT id FROM t UNION SELECT id FROM t ORDER BY id", false},
		{"SELECT id FROM t ORDER BY id LIMIT 10", false},
		{"SELECT 1 AS x ORDER BY x", false},
	}
	for _, tc := range sqlCases {
		p, perr := syntax.Parse(tc.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", tc.sql, perr)
		}
		q := p.Statement.(*syntax.Query)
		if got := CheckPageShape(q) == nil; got != tc.wantShape {
			t.Errorf("%q: CheckPageShape==nil is %v, want %v (err=%v)", tc.sql, got, tc.wantShape, CheckPageShape(q))
		}
		assertPageShapeEquivalence(t, cat, tn, q, tc.sql)
	}

	// AST-only case: quoted uppercase "UNNEST" table function.
	quotedUnnest := &syntax.Query{
		Selects: []*syntax.Select{{
			Items: []*syntax.SelectItem{{Expr: colRef("x")}},
			From: &syntax.From{First: &syntax.TableFunc{
				Name:  &syntax.Ident{Name: "UNNEST", Quoted: true},
				Args:  []syntax.Expr{&syntax.ArrayLit{Elems: []syntax.Expr{intLit("1")}}},
				Alias: ident("x"),
			}},
		}},
		OrderBy: []*syntax.OrderItem{{Expr: colRef("x")}},
	}
	if err := CheckPageShape(quotedUnnest); err == nil {
		t.Error(`CheckPageShape("UNNEST") = nil, want error`)
	}
	assertPageShapeEquivalence(t, cat, tn, quotedUnnest, `AST "UNNEST"`)

	// Deterministic sweep over 2000 generated ASTs covering all clause combinations.
	rng := rand.New(rand.NewPCG(1, 2))
	buf := make([]byte, 16)
	var accepted, rejected int
	for i := range 2000 {
		for j := range buf {
			buf[j] = byte(rng.Uint32())
		}
		q := genPageShapeQuery(buf)
		if CheckPageShape(q) == nil {
			accepted++
		} else {
			rejected++
		}
		assertPageShapeEquivalence(t, cat, tn, q, "generated")
		_ = i
	}
	if accepted == 0 || rejected == 0 {
		t.Fatalf("generated ASTs did not exercise both branches: accepted=%d rejected=%d", accepted, rejected)
	}
}

func FuzzCheckPageShapeEquivalence(f *testing.F) {
	cat := newPageShapeCatalog(f)
	tn, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		f.Fatal(err)
	}
	for b := range byte(32) {
		f.Add([]byte{b, b >> 1, b ^ 0x55, b + 7, b * 3, b ^ 0xaa, b + 13, b * 5})
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		q := genPageShapeQuery(data)
		assertPageShapeEquivalence(t, cat, tn, q, "fuzz")
	})
}
