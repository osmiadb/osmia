package bind

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/functions"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

type watchTestCatalog struct {
	tables    map[string]*catalog.Table
	events    map[string]*catalog.Event
	streams   map[string]*catalog.Stream
	queues    map[string]*catalog.Queue
	consumers map[string]*catalog.Consumer
}

func (c watchTestCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns != catalog.PublicID {
		return catalog.NameTarget{}, false, nil
	}
	if t := c.tables[name]; t != nil {
		return t.Object(), true, nil
	}
	if ev := c.events[name]; ev != nil {
		return ev.Object(), true, nil
	}
	if s := c.streams[name]; s != nil {
		return s.Object(), true, nil
	}
	if q := c.queues[name]; q != nil {
		return q.Object(), true, nil
	}
	if cn := c.consumers[name]; cn != nil {
		return cn.Object(), true, nil
	}
	if tt := testTenantTypes[name]; tt != nil {
		return tt.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c watchTestCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	for _, t := range c.tables {
		if t.ID == id {
			return t, true, nil
		}
	}
	for _, ev := range c.events {
		if ev.ID == id {
			return ev, true, nil
		}
	}
	for _, s := range c.streams {
		if s.ID == id {
			return s, true, nil
		}
	}
	for _, q := range c.queues {
		if q.ID == id {
			return q, true, nil
		}
	}
	for _, cn := range c.consumers {
		if cn.ID == id {
			return cn, true, nil
		}
	}
	return tables{}.Descriptor(id)
}

func newWatchTestCatalog(t *testing.T) watchTestCatalog {
	t.Helper()
	i64 := types.Of(types.Int64)
	str := types.Of(types.String)
	ts := types.Of(types.Timestamp)
	nullI64, err := types.NullableOf(i64)
	if err != nil {
		t.Fatal(err)
	}
	arrI64, err := types.ArrayOf(i64)
	if err != nil {
		t.Fatal(err)
	}

	tbl := catalog.NewTable(101)
	for _, col := range []catalog.Column{
		{Name: "id", Type: i64},
		{Name: "name", Type: str},
		{Name: "u", Type: i64},
		{Name: "nu", Type: nullI64},
		{Name: "ts", Type: ts},
		{Name: "arr", Type: arrI64},
	} {
		if _, err := tbl.AddColumn(col.Name, col.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("u_key", []catalog.ColumnID{3}); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.AddUnique("nu_key", []catalog.ColumnID{4}); err != nil {
		t.Fatal(err)
	}

	comp := catalog.NewTable(102)
	for _, col := range []catalog.Column{
		{Name: "a", Type: i64},
		{Name: "b", Type: i64},
		{Name: "v", Type: str},
	} {
		if _, err := comp.AddColumn(col.Name, col.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := comp.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}

	tnTbl := catalog.NewTable(103)
	for _, col := range []catalog.Column{
		{Name: "tn", Type: typestest.Tenant(str)},
		{Name: "id", Type: i64},
		{Name: "v", Type: str},
	} {
		if _, err := tnTbl.AddColumn(col.Name, col.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := tnTbl.SetPrimaryKey("_pkey", []catalog.ColumnID{1, 2}); err != nil {
		t.Fatal(err)
	}
	tnTbl.TenantColumn, tnTbl.TenantType = 1, typestest.TenantTypeID

	au := catalog.NewTable(104)
	if _, err := au.AddColumn("a", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := au.AddColumn("name", str); err != nil {
		t.Fatal(err)
	}
	if err := au.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}

	o := catalog.NewTable(105)
	if _, err := o.AddColumn("id", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := o.AddColumn("aid", i64); err != nil {
		t.Fatal(err)
	}
	if _, err := o.AddColumn("v", str); err != nil {
		t.Fatal(err)
	}
	if err := o.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := o.AddLink(catalog.Link{
		Name:         "au",
		Columns:      []catalog.ColumnID{2},
		TargetTable:  au.ID,
		TargetSchema: catalog.PublicName,
		TargetName:   "au",
		Enforced:     true,
		TargetUnique: 0,
	}); err != nil {
		t.Fatal(err)
	}

	settings := catalog.NewTable(106)
	if _, err := settings.AddColumn("tn", typestest.Tenant(str)); err != nil {
		t.Fatal(err)
	}
	if _, err := settings.AddColumn("v", str); err != nil {
		t.Fatal(err)
	}
	if err := settings.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	settings.TenantColumn, settings.TenantType = 1, typestest.TenantTypeID

	tnUniq := catalog.NewTable(107)
	if _, err := tnUniq.AddColumn("tn", typestest.Tenant(str)); err != nil {
		t.Fatal(err)
	}
	if _, err := tnUniq.AddColumn("v", str); err != nil {
		t.Fatal(err)
	}
	if _, err := tnUniq.AddUnique("tn_key", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	tnUniq.TenantColumn, tnUniq.TenantType = 1, typestest.TenantTypeID

	st := catalog.NewStream(201)
	if _, err := st.Schema.AddColumn("msg", str); err != nil {
		t.Fatal(err)
	}
	ev := catalog.NewEvent(204)
	ev.Columns = []catalog.Column{{ID: 1, Name: "msg", Type: str, Stage: catalog.StagePublic}}
	ev.MaxColumnID = 1
	q := &catalog.Queue{ID: 202}
	if _, err := q.Schema.AddColumn("msg", str); err != nil {
		t.Fatal(err)
	}
	cn := catalog.NewConsumer(st.ID, catalog.PublicName, "s")
	cn.ID = 203

	return watchTestCatalog{
		tables: map[string]*catalog.Table{
			"t": tbl, "comp": comp, "tn": tnTbl,
			"au": au, "o": o, "settings": settings, "tn_uniq": tnUniq,
		},
		events:    map[string]*catalog.Event{"ev": ev},
		streams:   map[string]*catalog.Stream{"s": st},
		queues:    map[string]*catalog.Queue{"q": q},
		consumers: map[string]*catalog.Consumer{"c": cn},
	}
}

func bindWatch(t *testing.T, cat catalog.Reader, sql string, req Request) (Bound, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	return Bind(p, Catalog{Uses: cat, Reads: cat}, req)
}

func TestWatchabilityZeroValueFailsClosed(t *testing.T) {
	var zero Watchability
	if zero.IsWatchable() {
		t.Fatal("zero Watchability reported watchable")
	}
	if got := reasonOf(zero.Err()); got != reasons.InvalidRequest {
		t.Fatalf("zero Watchability.Err() reason = %v, want INVALID_REQUEST", got)
	}
	if zero.MsgBytes() != 0 {
		t.Fatalf("zero Watchability.MsgBytes() = %d, want 0", zero.MsgBytes())
	}
}

func TestWatchabilityRulesAllCategories(t *testing.T) {
	cat := newWatchTestCatalog(t)
	tn, err := tenant.Parse(typestest.TenantTypeID, "acme", "tenant")
	if err != nil {
		t.Fatal(err)
	}
	ro := Request{Query: true, ReadOnly: true}
	roPaginated := Request{Query: true, ReadOnly: true, Paginated: true}
	roTenant := Request{Query: true, ReadOnly: true, Scope: ScopeOf(tn)}

	cases := []struct {
		name string
		sql  string
		req  Request
		want bool
	}{
		// Rule 1: SELECT only.
		{"plain select", "SELECT id FROM t", ro, true},
		{"explain select", "EXPLAIN SELECT id FROM t", ro, false},
		{"insert", "INSERT INTO t (id, name, u, ts, arr) VALUES (1, 'a', 1, TIMESTAMP '2026-01-01T00:00:00Z', ARRAY[])", Request{}, false},
		{"update", "UPDATE t SET name = 'b' WHERE id = 1", Request{}, false},
		{"delete", "DELETE FROM t WHERE id = 1", Request{}, false},
		{"create table", "CREATE TABLE x (id INT64, PRIMARY KEY (id))", Request{}, false},

		// Rule 2: no CROSS TENANT.
		{"cross tenant", "CROSS TENANT SELECT id FROM tn", ro, false},
		{"cross tenant excluding fenced", "CROSS TENANT EXCLUDING FENCED SELECT id FROM tn", ro, false},

		// Rule 3: no non-OCC sources (including unreferenced CTEs).
		{"system tables", "SELECT * FROM system.tables", ro, false},
		{"system auto_increments", "SELECT * FROM system.auto_increments", ro, false},
		{"unused cte system view", "WITH x AS (SELECT * FROM system.tables) SELECT id FROM t", ro, false},
		{"unsettled_events readonly", "SELECT * FROM unsettled_events(c)", ro, false},
		{"unsettled_events rw", "SELECT * FROM unsettled_events(c)", Request{}, false},
		{"unused cte unsettled_events", "WITH x AS (SELECT * FROM unsettled_events(c)) SELECT id FROM t", ro, false},
		{"stream allowed", "SELECT _seq FROM s", ro, true},
		{"scheduled_events allowed", "SELECT _seq FROM scheduled_events(s)", ro, true},
		{"dead_letters allowed", "SELECT _event_id FROM dead_letters(c)", ro, true},

		// Rule 4: forbidden volatile/transaction functions (including unused CTEs).
		{"now in select", "SELECT NOW() FROM t", ro, false},
		{"now in where", "SELECT id FROM t WHERE ts > NOW()", ro, false},
		{"now in optional", "SELECT id FROM t WHERE OPTIONAL (ts > NOW())", ro, false},
		{"now in having", "SELECT id, count(*) FROM t GROUP BY id HAVING max(ts) < NOW()", ro, false},
		{"now in unused cte", "WITH x AS (SELECT NOW() AS n) SELECT id FROM t", ro, false},
		{"uuidv7 in select", "SELECT uuidv7() FROM t", ro, false},
		{"uuidv4 in order by", "SELECT id FROM t ORDER BY uuidv4()", ro, false},
		{"uuidv7 in unused cte", "WITH x AS (SELECT uuidv7() AS u) SELECT id FROM t", ro, false},
		{"pure functions allowed", "SELECT lower(name), abs(id) FROM t", ro, true},

		// Rule 5: LIMIT and ARRAY determinism.
		{"limit no order", "SELECT id FROM t LIMIT 5", ro, false},
		{"limit non-unique order", "SELECT id FROM t ORDER BY name LIMIT 5", ro, false},
		{"limit pk order", "SELECT id FROM t ORDER BY id LIMIT 5", ro, true},
		{"limit non-null unique order", "SELECT id FROM t ORDER BY u LIMIT 5", ro, true},
		{"limit nullable unique order", "SELECT id FROM t ORDER BY nu LIMIT 5", ro, false},
		{"limit pk pinned", "SELECT name FROM t WHERE id = $p LIMIT 5", ro, true},
		{"limit nullable unique pinned", "SELECT name FROM t WHERE nu = $p LIMIT 5", ro, true},
		{"limit pk pinned with optional", "SELECT name FROM t WHERE id = $p AND OPTIONAL (name = $n) LIMIT 5", ro, true},
		{"limit pk only in optional", "SELECT name FROM t WHERE OPTIONAL (id = $p) LIMIT 5", ro, false},
		{"limit pk in or", "SELECT name FROM t WHERE id = 1 OR id = 2 LIMIT 5", ro, false},
		{"limit pk eq other col", "SELECT name FROM t WHERE id = u LIMIT 5", ro, false},
		{"limit composite pk split where+order", "SELECT v FROM comp WHERE a = 1 ORDER BY b LIMIT 5", ro, true},
		{"limit composite pk missing col", "SELECT v FROM comp ORDER BY a LIMIT 5", ro, false},
		{"limit tenant table non-tenant pk", "SELECT v FROM tn ORDER BY id LIMIT 5", roTenant, true},
		{"limit zero const", "SELECT name FROM t LIMIT 0", ro, true},
		{"limit zero cast", "SELECT name FROM t LIMIT CAST(0 AS INT64)", ro, true},
		{"limit null no order", "SELECT name FROM t LIMIT NULL", ro, false},
		{"limit param no order", "SELECT name FROM t LIMIT $n", ro, false},
		{"no from with limit", "SELECT 1 LIMIT 5", ro, true},
		{"ungrouped agg with limit", "SELECT count(*) FROM t LIMIT 5", ro, true},
		{"paginated top-level non-unique order", "SELECT id FROM t ORDER BY name", roPaginated, true},
		{"paginated with bad subquery", "SELECT id FROM t WHERE id IN (SELECT id FROM t LIMIT 1) ORDER BY name", roPaginated, false},

		// ORDER BY SWITCH.
		{"switch all branches unique", "SELECT id FROM t ORDER BY SWITCH $s WHEN 'a' THEN id WHEN 'b' THEN name, id END LIMIT 5", ro, true},
		{"switch one branch non-unique", "SELECT id FROM t ORDER BY SWITCH $s WHEN 'a' THEN id WHEN 'b' THEN name END LIMIT 5", ro, false},
		{"switch atMostOneRow", "SELECT id FROM t WHERE id = 1 ORDER BY SWITCH $s WHEN 'a' THEN name WHEN 'b' THEN ts END LIMIT 5", ro, true},

		// ARRAY(<query>).
		{"array no order", "SELECT ARRAY(SELECT name FROM t) FROM t", ro, false},
		{"array pk order", "SELECT ARRAY(SELECT name FROM t ORDER BY id) FROM t", ro, true},
		{"array pk pinned", "SELECT ARRAY(SELECT name FROM t WHERE id = 1) FROM t", ro, true},
		{"array group by ordered", "SELECT ARRAY(SELECT name FROM t GROUP BY name ORDER BY name) FROM t", ro, true},
		{"array group by unordered", "SELECT ARRAY(SELECT name FROM t GROUP BY name) FROM t", ro, false},
		{"array limit zero", "SELECT ARRAY(SELECT name FROM t LIMIT 0) FROM t", ro, true},
		{"array ungrouped agg", "SELECT ARRAY(SELECT count(*) FROM t) FROM t", ro, true},

		// EXISTS (<query>).
		{"exists pos int literal limit", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS u LIMIT 1)", ro, true},
		{"exists zero limit", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS u LIMIT 0)", ro, true},
		{"exists param limit no order", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS u LIMIT $n)", ro, false},
		{"exists neg limit no order", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS u LIMIT -1)", ro, false},
		{"exists with nested unordered IN limit", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS t1 WHERE t1.id IN (SELECT id FROM t AS v LIMIT 1) LIMIT 1)", ro, false},

		// Events unique order.
		{"event limit seq", "SELECT msg FROM ev ORDER BY _seq LIMIT 5", ro, true},
		{"event limit event_id", "SELECT msg FROM ev ORDER BY _event_id LIMIT 5", ro, true},
		{"event limit emitted_at", "SELECT msg FROM ev ORDER BY _emitted_at LIMIT 5", ro, false},
		{"stream limit seq", "SELECT msg FROM s ORDER BY _seq LIMIT 5", ro, true},
		{"stream limit event_id", "SELECT msg FROM s ORDER BY _event_id LIMIT 5", ro, true},
		{"stream limit emitted_at", "SELECT msg FROM s ORDER BY _emitted_at LIMIT 5", ro, false},
		{"scheduled limit seq", "SELECT msg FROM scheduled_events(s) ORDER BY _seq LIMIT 5", ro, true},
		{"scheduled limit event_id", "SELECT msg FROM scheduled_events(s) ORDER BY _event_id LIMIT 5", ro, true},
		{"dead_letters limit event_id", "SELECT msg FROM dead_letters(c) ORDER BY _event_id LIMIT 5", ro, true},
		{"dead_letters limit seq rejected", "SELECT msg FROM dead_letters(c) ORDER BY _seq LIMIT 5", ro, false},

		// GROUP BY and FILL.
		{"group by all ordered", "SELECT name, count(*) FROM t GROUP BY name ORDER BY name LIMIT 5", ro, true},
		{"group by alias ordered", "SELECT name AS n, count(*) FROM t GROUP BY name ORDER BY n LIMIT 5", ro, true},
		{"group by expr ordered", "SELECT id + 1 AS k, count(*) FROM t GROUP BY id + 1 ORDER BY k LIMIT 5", ro, true},
		{"group by missing key", "SELECT name, u, count(*) FROM t GROUP BY name, u ORDER BY name LIMIT 5", ro, false},
		{"group by pinned no fill", "SELECT name, count(*) FROM t WHERE name = 'a' GROUP BY name LIMIT 5", ro, true},
		{"group by fill ordered", "SELECT date_trunc('day', ts, 'UTC') AS d, count(*) FROM t GROUP BY date_trunc('day', ts, 'UTC') FILL FROM TIMESTAMP '2026-01-01T00:00:00Z' TO TIMESTAMP '2026-01-02T00:00:00Z' STEP '1 day' TIME ZONE 'UTC' ORDER BY d LIMIT 5", ro, true},
		{"group by fill unordered", "SELECT date_trunc('day', ts, 'UTC') AS d, count(*) FROM t GROUP BY date_trunc('day', ts, 'UTC') FILL FROM TIMESTAMP '2026-01-01T00:00:00Z' TO TIMESTAMP '2026-01-02T00:00:00Z' STEP '1 day' TIME ZONE 'UTC' LIMIT 5", ro, false},

		// DISTINCT and UNION [ALL].
		{"distinct all ordered", "SELECT DISTINCT name, u FROM t ORDER BY name, u LIMIT 5", ro, true},
		{"distinct missing item", "SELECT DISTINCT name, u FROM t ORDER BY name LIMIT 5", ro, false},
		{"distinct where pinned", "SELECT DISTINCT name, u FROM t WHERE name = 'a' ORDER BY u LIMIT 5", ro, true},
		{"union all full ordered", "SELECT name, u FROM t UNION ALL SELECT name, u FROM t ORDER BY name, u LIMIT 5", ro, true},
		{"union all missing item", "SELECT name, u FROM t UNION ALL SELECT name, u FROM t ORDER BY name LIMIT 5", ro, false},
		{"union where pin ignored", "SELECT name, u FROM t WHERE name = 'a' UNION SELECT name, u FROM t ORDER BY u LIMIT 5", ro, false},

		// 1-item and 2-item unnest.
		{"unnest 1-item full ordered", "SELECT x FROM unnest(ARRAY[1, 2]) AS x ORDER BY x LIMIT 1", ro, true},
		{"unnest 1-item unordered", "SELECT x FROM unnest(ARRAY[1, 2]) AS x LIMIT 1", ro, false},
		{"unnest 2-item pk only rejected", "SELECT t.id, x FROM t, unnest(t.arr) AS x ORDER BY t.id LIMIT 5", ro, false},
		{"unnest 2-item pk pinned rejected", "SELECT t.id, x FROM t, unnest(t.arr) AS x WHERE t.id = 1 LIMIT 5", ro, false},
		{"unnest 2-item full ordered", "SELECT t.id, x FROM t, unnest(t.arr) AS x ORDER BY t.id, x LIMIT 5", ro, true},
		{"unnest 2-item pinned + ordered", "SELECT t.id, x FROM t, unnest(t.arr) AS x WHERE t.id = 1 ORDER BY x LIMIT 5", ro, true},
		{"unnest 2-item optional pin rejected", "SELECT t.id, x FROM t, unnest(t.arr) AS x WHERE OPTIONAL (t.id = $p) ORDER BY x LIMIT 5", ro, false},

		// WITH CTE propagation and unreferenced CTE checks.
		{"unused cte bad limit", "WITH c AS (SELECT name FROM t LIMIT 5) SELECT id FROM t", ro, false},
		{"cte projects pk", "WITH c AS (SELECT id AS uid, name FROM t) SELECT name FROM c ORDER BY uid LIMIT 5", ro, true},
		{"cte chain projects pk", "WITH c1 AS (SELECT id AS a, name FROM t), c2 AS (SELECT a AS b, name FROM c1) SELECT name FROM c2 ORDER BY b LIMIT 5", ro, true},
		{"cte pins composite pk part", "WITH c AS (SELECT b, v FROM comp WHERE a = 1) SELECT v FROM c ORDER BY b LIMIT 5", ro, true},
		{"cte optional pin not propagated", "WITH c AS (SELECT b, v FROM comp WHERE OPTIONAL (a = $p)) SELECT v FROM c ORDER BY b LIMIT 5", ro, false},
		{"cte drops pk", "WITH c AS (SELECT name FROM t) SELECT name FROM c ORDER BY name LIMIT 5", ro, false},
		{"cte transforms pk", "WITH c AS (SELECT id + 1 AS uid, name FROM t) SELECT name FROM c ORDER BY uid LIMIT 5", ro, false},
		{"cte 2-item unnest loses pk", "WITH c AS (SELECT t.id, x FROM t, unnest(t.arr) AS x) SELECT id FROM c ORDER BY id LIMIT 5", ro, false},
		{"cte distinct unique", "WITH c AS (SELECT DISTINCT name FROM t) SELECT name FROM c ORDER BY name LIMIT 5", ro, true},
		{"cte union dedup unique", "WITH c AS (SELECT name FROM t UNION SELECT name FROM t) SELECT name FROM c ORDER BY name LIMIT 5", ro, true},
		{"cte union then union all not unique", "WITH c AS (SELECT name FROM t UNION SELECT name FROM t UNION ALL SELECT name FROM t) SELECT name FROM c ORDER BY name LIMIT 5", ro, false},
		{"cte union all then union unique", "WITH c AS (SELECT name FROM t UNION ALL SELECT name FROM t UNION SELECT name FROM t) SELECT name FROM c ORDER BY name LIMIT 5", ro, true},
		{"cte group by projects key", "WITH c AS (SELECT name, count(*) AS n FROM t GROUP BY name) SELECT n FROM c ORDER BY name LIMIT 5", ro, true},
		{"cte group by omits key", "WITH c AS (SELECT count(*) AS n FROM t GROUP BY name) SELECT n FROM c ORDER BY n LIMIT 5", ro, false},
		{"cte nullable unique rejected for order", "WITH c AS (SELECT nu, name FROM t) SELECT name FROM c ORDER BY nu LIMIT 5", ro, false},
		{"cte nullable unique allowed for where pin", "WITH c AS (SELECT nu, name FROM t) SELECT name FROM c WHERE nu = $p LIMIT 5", ro, true},

		// Separate slot spaces: FROM vs GROUP BY vs result slots.
		{"distinct group by slot space", "SELECT DISTINCT v, count(*) AS c FROM comp WHERE a = 1 GROUP BY v ORDER BY c LIMIT 5", ro, false},
		{"array distinct group by slot space", "SELECT ARRAY(SELECT DISTINCT v FROM comp WHERE a = 1 GROUP BY v) FROM t", ro, false},
		{"group by link col order slot space", "SELECT aid, v, count(*) FROM o GROUP BY aid, v ORDER BY au.a, aid LIMIT 5", ro, false},
		{"cte group by link col slot space", "WITH c AS (SELECT au.a AS z, aid, count(*) AS n FROM o GROUP BY aid, v) SELECT n FROM c ORDER BY z, aid LIMIT 5", ro, false},
		{"group by link col mirror accepted", "SELECT aid, count(*) FROM o GROUP BY aid ORDER BY au.a LIMIT 5", ro, true},
		{"cte group by link col mirror accepted", "WITH c AS (SELECT au.a AS z, count(*) AS n FROM o GROUP BY aid) SELECT n FROM c ORDER BY z LIMIT 5", ro, true},

		// Tenant-only PRIMARY KEY and non-NULL UNIQUE tables guarantee at most one row.
		{"tenant-only pk order limit 1", "SELECT tn, v FROM settings ORDER BY tn LIMIT 1", roTenant, true},
		{"tenant-only pk where limit 1", "SELECT v FROM settings WHERE tn = $p LIMIT 1", roTenant, true},
		{"tenant-only pk bare limit 1", "SELECT v FROM settings LIMIT 1", roTenant, true},
		{"tenant-only unique order limit 1", "SELECT tn, v FROM tn_uniq ORDER BY tn LIMIT 1", roTenant, true},
		{"tenant-only unique where limit 1", "SELECT v FROM tn_uniq WHERE tn = $p LIMIT 1", roTenant, true},
		{"tenant-only unique bare limit 1", "SELECT v FROM tn_uniq LIMIT 1", roTenant, true},

		// Structural expression matching in ORDER BY for unnest queries.
		{"unnest 2-item repeated expr order", "SELECT t.id, x + 1 FROM t, unnest(t.arr) AS x ORDER BY t.id, x + 1 LIMIT 5", ro, true},
		{"unnest 1-item repeated expr order", "SELECT x + 1 FROM unnest(ARRAY[1,2]) AS x ORDER BY x + 1 LIMIT 5", ro, true},
		{"array unnest repeated expr order", "SELECT ARRAY(SELECT x + 1 FROM unnest(t.arr) AS x ORDER BY x + 1) FROM t", ro, true},
		{"unnest 1-item different expr rejected", "SELECT x + 1 FROM unnest(ARRAY[1,2]) AS x ORDER BY x + 2 LIMIT 5", ro, false},
		{"unnest 1-item aliased expr accepted", "SELECT x + 1 AS y FROM unnest(ARRAY[1,2]) AS x ORDER BY y LIMIT 5", ro, true},
		{"unnest 1-item aliased repeated expr accepted", "SELECT x + 1 AS y FROM unnest(ARRAY[1,2]) AS x ORDER BY x + 1 LIMIT 5", ro, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := bindWatch(t, cat, tc.sql, tc.req)
			if tc.want && err != nil {
				t.Fatalf("unexpected bind error for %q: %v", tc.sql, err)
			}
			got := b.Watchability.IsWatchable()
			if got != tc.want {
				t.Fatalf("Watchability(%q) = %t (err=%v, bindErr=%v), want %t", tc.sql, got, b.Watchability.Err(), err, tc.want)
			}
			if !tc.want && reasonOf(b.Watchability.Err()) != reasons.InvalidRequest {
				t.Fatalf("NotWatchable reason = %v, want INVALID_REQUEST", reasonOf(b.Watchability.Err()))
			}
		})
	}
}

func TestCheckWatchFunctionCoversAllDependences(t *testing.T) {
	for _, fn := range functions.All() {
		var out stmtOutput
		out.checkWatchFunction(fn, 0)
		got := out.watchability().IsWatchable()
		want := fn.Dependence() == functions.DependenceArguments ||
			(fn.Dependence() == functions.DependenceData && (fn == functions.DeadLetters || fn == functions.ScheduledEvents))
		if got != want {
			t.Errorf("function %s (kind=%v, dep=%v): watchable=%t, want %t", fn.Name(), fn.Kind(), fn.Dependence(), got, want)
		}
	}
	var out stmtOutput
	out.checkWatchFunction(functions.Function{}, 0)
	if !out.watchability().IsWatchable() {
		// Zero Function has zero Dependence (unknown value) and must fail closed.
		return
	}
	t.Fatal("zero Function (unknown Dependence) was allowed by checkWatchFunction")
}

func TestCatalogRefRecorderDeduplicatesAndSorts(t *testing.T) {
	cat := newWatchTestCatalog(t)
	var rec CatalogRefRecorder
	if rec.Wrap(nil) != nil {
		t.Fatal("Wrap(nil) must return nil")
	}
	wrapped := rec.Wrap(cat)
	if _, _, err := wrapped.Descriptor(101); err != nil {
		t.Fatal(err)
	}
	if _, _, err := wrapped.Name(catalog.PublicID, "t"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := wrapped.Name(catalog.PublicID, "missing"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := wrapped.Name(catalog.PublicID, "t"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := wrapped.Descriptor(101); err != nil {
		t.Fatal(err)
	}
	got := rec.Refs()
	want := []CatalogRef{
		NameCatalogRef(catalog.PublicID, "missing"),
		NameCatalogRef(catalog.PublicID, "t"),
		DescriptorCatalogRef(101),
	}
	if !slices.Equal(got, want) {
		t.Fatalf("Refs() = %+v, want %+v", got, want)
	}
	if !bytes.Equal(got[0].Key(), catalog.NameKey(catalog.PublicID, "missing")) {
		t.Fatalf("NameCatalogRef key mismatch")
	}
	if !bytes.Equal(got[2].Key(), catalog.DescriptorKey(101)) {
		t.Fatalf("DescriptorCatalogRef key mismatch")
	}
	if got[1].NameLen() != 1 || got[2].NameLen() != 0 {
		t.Fatalf("unexpected NameLen: %d, %d", got[1].NameLen(), got[2].NameLen())
	}
}

func TestWatchabilityOffsetsAndErrMessage(t *testing.T) {
	cat := newWatchTestCatalog(t)
	ro := Request{Query: true, ReadOnly: true}
	cases := []struct {
		name   string
		sql    string
		req    Request
		needle string
	}{
		{
			name:   "nested array ordering violation",
			sql:    "SELECT ARRAY(SELECT name FROM t) FROM t",
			req:    ro,
			needle: "ARRAY(",
		},
		{
			name:   "nested limit ordering violation",
			sql:    "SELECT id FROM t WHERE id IN (SELECT id FROM t LIMIT 1)",
			req:    ro,
			needle: "1)",
		},
		{
			name:   "top-level limit ordering violation",
			sql:    "SELECT id FROM t LIMIT 5",
			req:    ro,
			needle: "5",
		},
		{
			name:   "non-select statement violation",
			sql:    "DELETE FROM t WHERE id = 1",
			req:    Request{},
			needle: "DELETE",
		},
		{
			name:   "function violation reports offset once",
			sql:    "SELECT NOW() FROM t",
			req:    ro,
			needle: "NOW()",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b, err := bindWatch(t, cat, tc.sql, tc.req)
			if err != nil {
				t.Fatalf("bind %q: %v", tc.sql, err)
			}
			wantOffset := strings.Index(tc.sql, tc.needle)
			if wantOffset < 0 {
				t.Fatalf("needle %q not found in %q", tc.needle, tc.sql)
			}
			gotOffset := b.Watchability.Match(WatchabilityCases[int]{
				Watchable: func() int {
					t.Fatalf("%q unexpectedly watchable", tc.sql)
					return -1
				},
				NotWatchable: func(offset int, _ dberr.Msg) int { return offset },
			})
			if gotOffset != wantOffset {
				t.Fatalf("offset = %d, want %d for %q", gotOffset, wantOffset, tc.sql)
			}
			errStr := b.Watchability.Err().Error()
			wantSub := fmt.Sprintf("at offset %d", wantOffset)
			if !strings.Contains(errStr, wantSub) || strings.Count(errStr, "at offset") != 1 {
				t.Fatalf("Err() = %q, want substring %q exactly once", errStr, wantSub)
			}
		})
	}
}

func TestWatchabilityFillGuardsIgnoreWherePins(t *testing.T) {
	cat := newWatchTestCatalog(t)
	comp := cat.tables["comp"]
	i64 := types.Of(types.Int64)
	keyCol := column(0, 0, "a", dberr.IdentOf(comp.Columns[0]), i64)
	litOne := &Expr{typ: i64, form: ConstLeaf{}}
	where := &Expr{
		typ:  types.Of(types.Bool),
		form: CompareForm{Op: syntax.OpEq, Left: keyCol, Right: litOne},
	}
	groupKeyCol := column(0, 0, "a", dberr.IdentOf(comp.Columns[0]), i64)
	limitFive := &Expr{typ: i64, form: ConstLeaf{}}
	q := &Query{
		From:  []FromItem{{Source: &Table{Def: comp}}},
		Where: where,
		Grouping: Grouping{
			Keys: []*Expr{keyCol},
			Fill: &Fill{},
		},
		Items: []*Expr{groupKeyCol},
		Limit: limitFive,
	}
	chk := watchChecker{
		out:  &stmtOutput{},
		pass: &passGates{},
		memo: map[*Query]cteKeySummary{},
	}
	if chk.atMostOneRow(q) {
		t.Fatal("atMostOneRow returned true for GROUP BY ... FILL despite WHERE pin")
	}
	if chk.hasUniqueOrderWithKeys(q, nil) {
		t.Fatal("hasUniqueOrderWithKeys returned true for unordered GROUP BY ... FILL despite WHERE pin")
	}
	sum := chk.computeCTEUniqueKeys(q)
	if sum.atMostOne || len(sum.keys) != 1 {
		t.Fatalf("computeCTEUniqueKeys(FILL) = %+v, want atMostOne=false and 1 key", sum)
	}
	distinctFill := &Query{
		From:  q.From,
		Where: where,
		Grouping: Grouping{
			Keys: []*Expr{keyCol},
			Fill: &Fill{},
		},
		Items:    []*Expr{groupKeyCol},
		Distinct: true,
	}
	if chk.hasUniqueOrderWithKeys(distinctFill, nil) {
		t.Fatal("hasUniqueOrderWithKeys returned true for DISTINCT GROUP BY ... FILL despite WHERE pin")
	}
}
