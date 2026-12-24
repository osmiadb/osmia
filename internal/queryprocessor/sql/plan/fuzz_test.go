package plan

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/gen/defs/statements"
	"github.com/osmiadb/osmia/internal/opt"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

type fuzzCatalog struct {
	byName map[string]catalog.NameTarget
	byID   map[catalog.ObjectID]catalog.Descriptor
}

func (c fuzzCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.NoNamespace && name == catalog.PublicName {
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	}
	if ns != catalog.PublicID {
		return catalog.NameTarget{}, false, nil
	}
	t, ok := c.byName[name]
	return t, ok, nil
}

func (c fuzzCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	d, ok := c.byID[id]
	return d, ok, nil
}

func newFuzzCatalog(t testing.TB) fuzzCatalog {
	t.Helper()
	const (
		tkID       catalog.ObjectID = 2
		amountID   catalog.ObjectID = 3
		plansID    catalog.ObjectID = 10
		orgsID     catalog.ObjectID = 11
		itemsID    catalog.ObjectID = 12
		settingsID catalog.ObjectID = 13
		evID       catalog.ObjectID = 20
		jobsID     catalog.ObjectID = 21
		workerID   catalog.ObjectID = 30
		schedID    catalog.ObjectID = 40
	)
	tkType := types.NominalOf(types.NominalTarget{ID: tkID, Schema: "public", Name: "tk_string", IsTenant: true}, types.Of(types.String))
	dec122, err := types.DecimalOf(12, 2)
	if err != nil {
		t.Fatal(err)
	}
	amountType := types.NominalOf(types.NominalTarget{ID: amountID, Schema: "public", Name: "amount"}, dec122)
	nullInt, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	nullDec, err := types.NullableOf(dec122)
	if err != nil {
		t.Fatal(err)
	}
	tagsType, err := types.ArrayOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	metaType, err := types.StructOf([]types.Field{
		{ID: 1, Name: "city", Type: types.Of(types.String)},
		{ID: 2, Name: "rank", Type: nullInt},
	})
	if err != nil {
		t.Fatal(err)
	}
	attrsType, err := types.MapOf(types.Of(types.String), types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}

	plans := catalog.NewTable(plansID)
	plans.Shared = true
	for _, col := range []catalog.Column{
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "name", Type: types.Of(types.String)},
		{Name: "tier", Type: types.Of(types.Int64)},
		{Name: "parent_id", Type: nullInt},
	} {
		if _, err := plans.AddColumn(col.Name, col.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := plans.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := plans.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := plans.AddLink(catalog.Link{
		Name: "parent", Columns: []catalog.ColumnID{4},
		TargetTable: plansID, TargetSchema: "public", TargetName: "plans",
	}); err != nil {
		t.Fatal(err)
	}

	orgs := catalog.NewTable(orgsID)
	for _, col := range []catalog.Column{
		{Name: "tn", Type: tkType},
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "name", Type: types.Of(types.String)},
		{Name: "plan_id", Type: types.Of(types.Int64)},
		{Name: "parent_id", Type: nullInt},
	} {
		if _, err := orgs.AddColumn(col.Name, col.Type); err != nil {
			t.Fatal(err)
		}
	}
	orgs.TenantColumn, orgs.TenantType = 1, 2
	if err := orgs.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := orgs.AddIndex(3); err != nil {
		t.Fatal(err)
	}
	if _, err := orgs.AddLink(catalog.Link{
		Name: "plan", Columns: []catalog.ColumnID{4},
		TargetTable: plansID, TargetSchema: "public", TargetName: "plans", Enforced: true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := orgs.AddLink(catalog.Link{
		Name: "parent", Columns: []catalog.ColumnID{5},
		TargetTable: orgsID, TargetSchema: "public", TargetName: "orgs",
	}); err != nil {
		t.Fatal(err)
	}

	items := catalog.NewTable(itemsID)
	for _, col := range []catalog.Column{
		{Name: "tn", Type: tkType},
		{Name: "id", Type: types.Of(types.Int64)},
		{Name: "org_id", Type: types.Of(types.Int64)},
		{Name: "code", Type: types.Of(types.String)},
		{Name: "score", Type: types.Of(types.Int64)},
		{Name: "amt", Type: amountType},
		{Name: "price", Type: nullDec},
		{Name: "ratio", Type: types.Of(types.Float64)},
		{Name: "doc", Type: types.Of(types.JSON)},
		{Name: "tags", Type: tagsType},
		{Name: "meta", Type: metaType},
		{Name: "attrs", Type: attrsType},
		{Name: "created_at", Type: types.Of(types.Timestamp)},
	} {
		if _, err := items.AddColumn(col.Name, col.Type); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := items.AddColumn("computed", types.Of(types.String)); err != nil {
		t.Fatal(err)
	}
	items.Columns[len(items.Columns)-1].Generated = &catalog.Expression{SQL: "doc->>'k'"}
	items.TenantColumn, items.TenantType = 1, 2
	if err := items.SetPrimaryKey("_pkey", []catalog.ColumnID{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := items.AddUnique("uq_code", []catalog.ColumnID{4}); err != nil {
		t.Fatal(err)
	}
	for _, colID := range []catalog.ColumnID{3, 5, 10} {
		if _, err := items.AddIndex(colID); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := items.AddCheck("score_nonneg", catalog.Expression{SQL: "score >= 0"}); err != nil {
		t.Fatal(err)
	}
	orgLinkID, err := items.AddLink(catalog.Link{
		Name: "org", Columns: []catalog.ColumnID{3},
		TargetTable: orgsID, TargetSchema: "public", TargetName: "orgs", Enforced: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	orgs.IncomingTableLinks = []catalog.IncomingTableLink{{
		ChildKind: catalog.KindTable, Table: itemsID, Link: orgLinkID,
		TableName: "public.items", LinkName: "org", Enforced: true,
	}}

	settings := catalog.NewTable(settingsID)
	for _, col := range []catalog.Column{
		{Name: "k", Type: types.Of(types.String)},
		{Name: "v", Type: types.Of(types.String)},
	} {
		if _, err := settings.AddColumn(col.Name, col.Type); err != nil {
			t.Fatal(err)
		}
	}
	if err := settings.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}

	ev := catalog.NewStream(evID)
	ev.Schema = catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns: []catalog.Column{
				{ID: 1, Name: "tn", Type: tkType},
				{ID: 2, Name: "item_id", Type: types.Of(types.Int64)},
				{ID: 3, Name: "amount", Type: dec122},
				{ID: 4, Name: "kind", Type: types.Of(types.String)},
			},
			MaxColumnID:  4,
			TenantColumn: 1,
			TenantType:   2,
			Links: []catalog.Link{{
				ID: 1, Name: "item", Columns: []catalog.ColumnID{2},
				TargetTable: itemsID, TargetSchema: "public", TargetName: "items",
			}},
			MaxLinkID: 1,
		},
	}
	if _, err := ev.Schema.AddCheck("amount_nonneg", catalog.Expression{SQL: "amount >= 0"}); err != nil {
		t.Fatal(err)
	}

	jobs := &catalog.Queue{ID: jobsID}
	jobs.Schema = catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns: []catalog.Column{
				{ID: 1, Name: "tn", Type: tkType},
				{ID: 2, Name: "item_id", Type: types.Of(types.Int64)},
				{ID: 3, Name: "payload", Type: types.Of(types.String)},
			},
			MaxColumnID:  3,
			TenantColumn: 1,
			TenantType:   2,
		},
	}
	jobs.DeliveryPolicy = catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000}
	jobs.TenantDeliveryLimits = catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)}

	worker := &catalog.Consumer{
		ID:                   workerID,
		Stream:               evID,
		StreamSchema:         "public",
		StreamName:           "ev",
		Start:                catalog.StartEarliest{},
		DeliveryPolicy:       catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000},
		TenantDeliveryLimits: catalog.TenantDeliveryLimits{MaxInflightPerTenant: opt.Some[uint64](16)},
	}

	sched := &catalog.Schedule{
		ID:             schedID,
		Cron:           "0 * * * *",
		TimeZone:       "UTC",
		MaxSizeBytes:   catalog.StreamMaxSizeMinBytes,
		DeliveryPolicy: catalog.DeliveryPolicy{AckWait: 30_000_000, MaxDeliver: 5, MaxDefer: catalog.ConsumerMaxDeferDefault, RetryDelayMin: 1_000_000, RetryDelayMax: 300_000_000},
	}

	tk := &catalog.NominalType{ID: tkID, Base: types.Of(types.String), IsTenant: true}
	amt := &catalog.NominalType{ID: amountID, Base: dec122}

	descs := []catalog.Descriptor{tk, amt, plans, orgs, items, settings, ev, jobs, worker, sched}
	byID := make(map[catalog.ObjectID]catalog.Descriptor, len(descs))
	for _, d := range descs {
		byID[d.Object().ID] = d
	}
	byName := map[string]catalog.NameTarget{
		"tk_string": tk.Object(),
		"amount":    amt.Object(),
		"plans":     plans.Object(),
		"orgs":      orgs.Object(),
		"items":     items.Object(),
		"settings":  settings.Object(),
		"ev":        ev.Object(),
		"jobs":      jobs.Object(),
		"w":         worker.Object(),
		"sched":     sched.Object(),
	}
	return fuzzCatalog{byName: byName, byID: byID}
}

type parseBindPlanSeed struct {
	sql        string
	mode       uint8
	wantReason opt.Val[reasons.Error]
}

var parseBindPlanSeeds = []parseBindPlanSeed{
	{sql: "SELECT id, code, org.name, org.plan.name, org.parent.name, org.(id, name) FROM items WHERE score >= $min ORDER BY id", mode: 0},
	{sql: "SELECT id, code FROM items WHERE OPTIONAL (score > $min) AND OPTIONAL (code = $code) ORDER BY SWITCH $sort DEFAULT 'id' WHEN 'id' THEN id DESC WHEN 'score' THEN score ASC END", mode: 1},
	{sql: "SELECT id, u FROM items, unnest(items.tags) AS u WHERE EXISTS (SELECT 1 FROM orgs AS o WHERE o.id = items.org_id AND o.plan.tier > 0)", mode: 0},
	{sql: "WITH top_items AS (SELECT id, org_id, score FROM items WHERE score > 0) SELECT id, score FROM top_items WHERE id IN (SELECT item_id FROM ev WHERE amount > 0) UNION ALL SELECT id, 0 FROM orgs", mode: 0},
	{sql: "SELECT sum(score), avg(score), sum(ratio), avg(ratio), round(ratio, 2), round_half_even(ratio, 0) FROM items GROUP BY org_id, ratio HAVING sum(score) >= 0", mode: 0},
	{sql: "SELECT round(1e308, 0), round(5e-324, 38), round(1.5e-39, 38), round_half_even(5.5e-39, 38) FROM items", mode: 0},
	{sql: "SELECT id, computed, meta.city, attrs['k'], doc->>'k', CAST(amt AS DECIMAL(12, 2)) FROM items WHERE id = $id ORDER BY id", mode: 1},
	{sql: "SELECT id, name FROM plans WHERE parent.tier >= 0 ORDER BY id", mode: 1},
	{sql: "INSERT INTO items (id, org_id, code, score, amt, ratio, doc, tags, meta, attrs, created_at) VALUES ($id, $org_id, $code, $score, $amt, 1.5e0, JSON '{}', ARRAY['a'], STRUCT('ny' AS city, NULL AS rank), MAP['a' => 'b'], TIMESTAMP '2026-01-01T00:00:00Z') ON CONFLICT (id) DO UPDATE SET code = excluded.code, score = items.score + 1 WHERE items.score >= 0 RETURNING id, computed", mode: 2},
	{sql: "INSERT INTO items (id, org_id, code, score, amt, ratio, doc, tags, meta, attrs, created_at) SELECT id, org_id, code, score, amt, ratio, doc, tags, meta, attrs, created_at FROM items ON CONFLICT (code) DO NOTHING RETURNING id", mode: 2},
	{sql: "INSERT INTO items (id, org_id, code, score, amt, ratio, doc, tags, meta, attrs, created_at) SELECT u.id, u.org_id, u.code, u.score, u.amt, u.ratio, u.doc, u.tags, u.meta, u.attrs, u.created_at FROM unnest($rows) AS u(id INT64, org_id INT64, code STRING, score INT64, amt public.amount, ratio FLOAT64, doc JSON, tags Array(STRING), meta Struct(city STRING, rank Nullable(INT64)), attrs Map(STRING, STRING), created_at TIMESTAMP) ON CONFLICT (code) DO NOTHING ON ROW ERROR SKIP RETURNING id", mode: 2},
	{sql: "INSERT INTO items (id, computed) VALUES (1, 'bad')", mode: 2, wantReason: opt.Some(reasons.InvalidRequest)},
	{sql: "UPDATE items SET OPTIONAL score = $score, code = $code WHERE org.name = $org_name AND id = $id RETURNING id", mode: 2},
	{sql: "DELETE FROM items WHERE id IN (SELECT id FROM items WHERE score < $min) RETURNING id", mode: 2},
	{sql: "EMIT INTO ev (item_id, amount, kind) VALUES ($item_id, $amount, 'ok') ORDERING KEY 'k' HEADERS MAP['a' => $h] VISIBLE AFTER INTERVAL '1 minute' NAMED 'n' ON CONFLICT IGNORE ON ROW ERROR SKIP RETURNING _event_id, _receipt", mode: 2},
	{sql: "EMIT ASYNC INTO ev (tn, item_id, amount, kind) VALUES (tn, id, CAST(amt AS DECIMAL(12, 2)), code) FROM items WHERE score > 0 RETURNING _event_id", mode: 2},
	{sql: "INSERT INTO dead_letters(w) (item_id, amount, kind, _dead_letter_reason) VALUES ($item_id, $amount, 'k', 'TERM') ON ROW ERROR SKIP RETURNING _event_id", mode: 2},
	{sql: "REDRIVE FROM dead_letters(w) AS d WHERE d._redrive_count = 0 LIMIT 10 RETURNING _event_id", mode: 2},
	{sql: "DELETE FROM dead_letters(w) WHERE _dead_lettered_at < $cutoff RETURNING _event_id", mode: 2},
	{sql: "SELECT _seq, _event_id, item.code FROM scheduled_events(ev) WHERE _visible_at > $now ORDER BY _seq", mode: 1},
	{sql: "SELECT _seq, _state FROM unsettled_events(w) WHERE _state = 'delivered' ORDER BY _seq", mode: 1},
	{sql: "SELECT _seq, _dead_lettered_at FROM dead_letters(w) ORDER BY _dead_lettered_at DESC", mode: 1},
	{sql: "ACK ON w $receipt", mode: 2},
	{sql: "DEFER ON w $receipt DELAY INTERVAL '30 seconds' REASON 'retry'", mode: 2},
	{sql: "CANCEL ON ev NAMED 'n'", mode: 2},
	{sql: "SEEK CONSUMER w TO SEQ $seq", mode: 2},
	{sql: "TRIGGER SCHEDULE sched AT $at RETURNING _event_id, _scheduled_at", mode: 5},
	{sql: "CROSS TENANT SELECT id, code FROM items WHERE org_id = $org_id ORDER BY id", mode: 3},
	{sql: "CROSS TENANT EXCLUDING FENCED SELECT id, score FROM items ORDER BY id", mode: 3},
	{sql: "EXPLAIN SELECT id, org.name FROM items WHERE score > $min ORDER BY SWITCH $s WHEN 'a' THEN id END", mode: 1},
	{sql: "SELECT table_name FROM system.tables ORDER BY table_name", mode: 3},
	{sql: "SELECT k, v FROM settings WHERE k = $k ORDER BY k", mode: 5},
	{sql: "CREATE TABLE t2 (tn public.tk_string, id INT64, raw JSON, computed STRING AS (raw->>'k') STORED, PRIMARY KEY (id), LINK org (id) TO orgs, CHECK (id >= 0)) TENANT KEY (tn)", mode: 5},
	{sql: "ALTER TABLE items ADD COLUMN note Nullable(STRING)", mode: 5},
	{sql: "ALTER TABLE items DROP COLUMN computed", mode: 5},
	{sql: "CREATE STREAM s2 (tn public.tk_string, x INT64) TENANT KEY (tn)", mode: 5},
	{sql: "CREATE QUEUE q2 (tn public.tk_string, x INT64) TENANT KEY (tn)", mode: 5},
	{sql: "CREATE CONSUMER w2 ON ev START AT EARLIEST WITH (max_deliver = 5)", mode: 5},
	{sql: "CREATE SCHEDULE sc2 WITH (cron = '0 * * * *', time_zone = 'UTC', max_size = '1 MiB', max_inflight = 4)", mode: 5},
}

func fuzzBindRequests(t testing.TB) []bind.Request {
	t.Helper()
	tn, err := tenant.Of(2, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	return []bind.Request{
		{Scope: bind.ScopeOf(tn), Query: true, ReadOnly: true, Paginated: false},
		{Scope: bind.ScopeOf(tn), Query: true, ReadOnly: true, Paginated: true},
		{Scope: bind.ScopeOf(tn), Query: false, ReadOnly: false, Paginated: false},
		{Query: true, ReadOnly: true, Paginated: false},
		{Query: true, ReadOnly: true, Paginated: true},
		{Query: false, ReadOnly: false, Paginated: false},
	}
}

func fuzzSendable(kind statements.Kind) bool {
	class := kind.Class()
	return class.Sends(statements.RpcQuery) || class.Sends(statements.RpcExecuteTx) || class.Sends(statements.RpcExecuteCatalogTx)
}

func inspectBuiltPlan(p Plan) {
	_ = Reads(p)
	_ = Scans(p)
	_ = StreamScans(p)
	_ = DeadLetterScans(p)
	_ = UnsettledScans(p)
	_ = CompletedScans(p)
	_ = Subqueries(p)
}

// TestFuzzParseBindPlanSeedsReachBuild verifies that every positive seed in
// parseBindPlanSeeds parses, binds, and reaches Build, and every negative seed
// fails Bind with its expected reason.
func TestFuzzParseBindPlanSeedsReachBuild(t *testing.T) {
	cat := newFuzzCatalog(t)
	reqs := fuzzBindRequests(t)
	for i, s := range parseBindPlanSeeds {
		parsed, perr := syntax.Parse(s.sql)
		if perr != nil {
			t.Errorf("seed %d (mode=%d) failed to parse: %s: %v", i, s.mode, s.sql, perr)
			continue
		}
		if !fuzzSendable(parsed.Statement.Kind()) {
			t.Errorf("seed %d (mode=%d) has non-sendable statement kind %s: %s", i, s.mode, parsed.Statement.Kind().Name(), s.sql)
			continue
		}
		req := reqs[int(s.mode)%len(reqs)]
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat, Snapshot: cat}, req)
		if want, isNeg := s.wantReason.Get(); isNeg {
			if err == nil {
				t.Errorf("negative seed %d (mode=%d) bound without error, want %v: %s", i, s.mode, want, s.sql)
				continue
			}
			derr, ok := errors.AsType[*dberr.Error](err)
			if !ok || derr.Reason() != want {
				t.Errorf("negative seed %d (mode=%d) bind error = %v, want %v: %s", i, s.mode, err, want, s.sql)
			}
			continue
		}
		if err != nil {
			t.Errorf("seed %d (mode=%d) failed to bind: %s: %v", i, s.mode, s.sql, err)
			continue
		}
		inspectBuiltPlan(Build(bound.Statement))
	}
}

// FuzzParseBindPlan drives syntax.Parse -> bind.Bind -> plan.Build (and plan
// inspection helpers) over a catalog containing tenanted, shared, global,
// indexed, linked, generated-column, nominal-type, stream, queue, consumer,
// and schedule objects.
func FuzzParseBindPlan(f *testing.F) {
	for _, s := range parseBindPlanSeeds {
		f.Add(s.sql, s.mode)
	}
	cat := newFuzzCatalog(f)
	reqs := fuzzBindRequests(f)
	f.Fuzz(func(t *testing.T, sql string, mode uint8) {
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			return
		}
		if !fuzzSendable(parsed.Statement.Kind()) {
			return
		}
		req := reqs[int(mode)%len(reqs)]
		bound, err := bind.Bind(parsed, bind.Catalog{Uses: cat, Reads: cat, Snapshot: cat}, req)
		if err != nil {
			if err.Error() == "" {
				t.Fatalf("Bind(%q, mode=%d) returned empty error", sql, mode)
			}
			if _, ok := errors.AsType[*dberr.Error](err); !ok {
				t.Fatalf("Bind(%q, mode=%d) returned non-dberr error %T: %v", sql, mode, err, err)
			}
			return
		}
		inspectBuiltPlan(Build(bound.Statement))
	})
}
