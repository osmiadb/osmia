package exec

import (
	"slices"
	"strings"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/queryprocessor/account"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/plan"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/txn"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
)

// eventsCatalog is a catalog in a test with the table public.p (code STRING,
// name STRING, PRIMARY KEY (code)), the Stream or the Queue public.ev, whose
// events have the columns k INT64, v STRING DEFAULT 'x', e Nullable(INT64),
// g INT64 AS (k * 10) STORED, and code Nullable(STRING), and the LINK pl
// (code) TO p, and, for a Stream, the Consumer public.w of ev.
type eventsCatalog struct {
	p        *catalog.Table
	events   catalog.Descriptor
	consumer *catalog.Consumer
}

func (c eventsCatalog) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns != catalog.PublicID:
	case name == "p":
		return c.p.Object(), true, nil
	case name == "ev":
		return c.events.Object(), true, nil
	case name == "w" && c.consumer != nil:
		return c.consumer.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c eventsCatalog) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	switch {
	case id == c.p.ID:
		return c.p, true, nil
	case id == c.events.Object().ID:
		return c.events, true, nil
	case c.consumer != nil && id == c.consumer.ID:
		return c.consumer, true, nil
	}
	return nil, false, nil
}

// newEventsCatalog returns the eventsCatalog of the kind kind.
func newEventsCatalog(t *testing.T, kind catalog.ObjectKind) eventsCatalog {
	t.Helper()
	p := catalog.NewTable(8)
	for _, name := range []string{"code", "name"} {
		if _, err := p.AddColumn(name, types.Of(types.String)); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.SetPrimaryKey("_pkey", []catalog.ColumnID{1}); err != nil {
		t.Fatal(err)
	}
	nullInt64, err := types.NullableOf(types.Of(types.Int64))
	if err != nil {
		t.Fatal(err)
	}
	nullString, err := types.NullableOf(types.Of(types.String))
	if err != nil {
		t.Fatal(err)
	}
	ev := catalog.NewTable(7)
	for _, c := range []catalog.Column{{Name: "k", Type: types.Of(types.Int64)}, {Name: "v", Type: types.Of(types.String)}, {Name: "e", Type: nullInt64}, {Name: "g", Type: types.Of(types.Int64)}, {Name: "code", Type: nullString}} {
		if _, err := ev.AddColumn(c.Name, c.Type); err != nil {
			t.Fatal(err)
		}
	}
	ev.Columns[1].Default = &catalog.Expression{SQL: "'x'"}
	ev.Columns[3].Generated = &catalog.Expression{SQL: "k * 10"}
	if _, err := ev.AddLink(catalog.Link{Name: "pl", Columns: []catalog.ColumnID{5}, TargetTable: 8, TargetSchema: "public", TargetName: "p", Enforced: false}); err != nil {
		t.Fatal(err)
	}
	events := catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: ev.Columns, MaxColumnID: ev.MaxColumnID, MaxLinkID: ev.MaxLinkID, Links: ev.Links}}
	switch kind {
	case catalog.KindQueue:
		return eventsCatalog{p: p, events: &catalog.Queue{ID: 7, Schema: events}}
	case catalog.KindEvent:
		evObj := catalog.NewEvent(7)
		evObj.Columns = ev.Columns
		evObj.MaxColumnID = ev.MaxColumnID
		return eventsCatalog{p: p, events: evObj}
	case catalog.KindNamespace, catalog.KindTable, catalog.KindStream, catalog.KindConsumer, catalog.KindType, catalog.KindSchedule:
	}
	s := catalog.NewStream(7)
	s.Schema = events
	w := catalog.NewConsumer(7, "public", "ev")
	w.ID = 9
	return eventsCatalog{p: p, events: s, consumer: w}
}

// usedEvents is a Txn that keeps the columns of the events of public.ev
// and the LINKs that the statements use. It has no other method of a
// transaction.
type usedEvents struct {
	Txn
	use   txn.ColumnUse
	links []string
	types []string
	// defs counts the uses of the definition of public.ev.
	defs int
}

func (u *usedEvents) UseTable(catalog.ObjectID, string, string, dberr.Ident) {}
func (u *usedEvents) UseType(_ catalog.ObjectID, schema, name string, _ dberr.Ident) {
	u.types = append(u.types, schema+"."+name)
}
func (u *usedEvents) UseSchedule(catalog.ObjectID, string, string, dberr.Ident) {}
func (u *usedEvents) UseEvent(id catalog.ObjectID, schema, object string, _ dberr.Ident) {
	u.useDef(id, schema, object)
}
func (u *usedEvents) UseStream(id catalog.ObjectID, schema, object string, _ dberr.Ident) {
	u.useDef(id, schema, object)
}
func (u *usedEvents) UseQueue(id catalog.ObjectID, schema, object string, _ dberr.Ident) {
	u.useDef(id, schema, object)
}
func (u *usedEvents) UseLink(id catalog.ObjectID, link catalog.LinkID, owner, name string, _ dberr.Ident) {
	u.links = append(u.links, owner+"."+name)
	if id != 7 || link != 1 {
		panic("the statement used another LINK than the LINK 1 of the events 7")
	}
}

func (u *usedEvents) useDef(id catalog.ObjectID, schema, object string) {
	if id != 7 || schema != "public" || object != "ev" {
		panic("the statement used the definition of another object than public.ev")
	}
	u.defs++
}

func (u *usedEvents) UseColumns(*catalog.Table, string, string, dberr.Ident, txn.ColumnUse) {}
func (u *usedEvents) UseStreamColumns(ref catalog.StreamRef, schema, object string, _ dberr.Ident, use txn.ColumnUse) {
	u.recordEventColumns(ref.ID, ref.Events.Columns, schema, object, use)
}
func (u *usedEvents) UseDeadLettersColumns(dl catalog.DeadLetters, schema, object string, _ dberr.Ident, use txn.ColumnUse) {
	u.recordEventColumns(dl.EventsObjectID, dl.Events.Columns, schema, object, use)
}
func (u *usedEvents) UseEventColumns(ref catalog.EventRef, schema, object string, _ dberr.Ident, use txn.ColumnUse) {
	u.recordEventColumns(ref.ID, ref.Def.Columns, schema, object, use)
}

func (u *usedEvents) recordEventColumns(id catalog.ObjectID, cols []catalog.Column, schema, object string, use txn.ColumnUse) {
	if id != 7 {
		return
	}
	if schema != "public" || object != "ev" || len(cols) != 5 {
		panic("the statement used the columns of another object than public.ev")
	}
	u.use.Read = append(u.use.Read, use.Read...)
	u.use.Written = append(u.use.Written, use.Written...)
	u.use.Defaults = append(u.use.Defaults, use.Defaults...)
	u.use.Generated = append(u.use.Generated, use.Generated...)
}

// A statement records the columns of the events of a Stream or a Queue that
// it reads, as of a table: the columns that FROM the Stream,
// scheduled_events(), dead_letters(), RETURNING, and the WHERE of a REDRIVE
// and of a DELETE FROM dead_letters() name, also through *, the columns of
// the LINKs that it follows, and the columns that the expressions of the
// generated columns that an EMIT or an INSERT INTO dead_letters() computes
// read. An EMIT and an INSERT INTO dead_letters() record each column of the
// events that they write by its name, the columns whose DEFAULT they use,
// and each generated column, and no system column of the DLQ. A statement
// that follows a LINK of the events records the LINK, with the object of
// the events, and a read or a write of the DLQ of a Consumer uses the
// definition of its Stream. An EMIT uses the definition of its object when
// it runs.
func TestAStatementUsesTheColumnsOfTheEventsThatItNames(t *testing.T) {
	type ids = []catalog.ColumnID
	for _, kind := range []catalog.ObjectKind{catalog.KindStream, catalog.KindQueue, catalog.KindEvent} {
		dlq := "ev"
		if kind == catalog.KindStream {
			dlq = "w"
		}
		for _, c := range []struct {
			sql    string
			use    txn.ColumnUse
			links  []string
			stream bool
			event  bool
			legacy bool
		}{
			{sql: "SELECT e FROM ev", use: txn.ColumnUse{Read: ids{3}}, stream: true},
			{sql: "SELECT * FROM ev", use: txn.ColumnUse{Read: ids{1, 2, 3, 4, 5}}, stream: true},
			{sql: "SELECT count(*) FROM ev", use: txn.ColumnUse{}, stream: true},
			{sql: "SELECT k FROM scheduled_events(ev) WHERE e = 1", use: txn.ColumnUse{Read: ids{1, 3}}, legacy: true},
			{sql: "SELECT _receipt FROM scheduled_events(ev)", use: txn.ColumnUse{}, legacy: true},
			{sql: "SELECT ev.pl.name FROM scheduled_events(ev)", use: txn.ColumnUse{Read: ids{5}}, links: []string{"public.ev.pl"}, legacy: true},
			{sql: "SELECT e FROM dead_letters(" + dlq + ")", use: txn.ColumnUse{Read: ids{3}}, legacy: true},
			{sql: "SELECT * FROM dead_letters(" + dlq + ")", use: txn.ColumnUse{Read: ids{1, 2, 3, 4, 5}}, legacy: true},
			{sql: "EMIT INTO ev (k) VALUES (1)", use: txn.ColumnUse{Read: ids{1}, Written: ids{1}, Defaults: ids{2, 3, 5}, Generated: ids{4}}},
			{sql: "EMIT INTO ev (k, e) VALUES (1, 2) RETURNING e", use: txn.ColumnUse{Read: ids{1, 3}, Written: ids{1, 3}, Defaults: ids{2, 5}, Generated: ids{4}}},
			{sql: "EMIT INTO ev (k, code) VALUES (s.k, s.code) FROM scheduled_events(ev) AS s", use: txn.ColumnUse{Read: ids{1, 1, 5}, Written: ids{1, 5}, Defaults: ids{2, 3}, Generated: ids{4}}, legacy: true},
			{sql: "EMIT INTO ev (k, e, _headers) VALUES (1, 2, MAP['a' => 'b']) RETURNING e, _headers", use: txn.ColumnUse{Read: ids{1, 3}, Written: ids{1, 3}, Defaults: ids{2, 5}, Generated: ids{4}}, event: true},
			{sql: "REDRIVE FROM dead_letters(" + dlq + ") WHERE e IS NULL", use: txn.ColumnUse{Read: ids{3}}, legacy: true},
			{sql: "DELETE FROM dead_letters(" + dlq + ") WHERE k = 1 RETURNING e", use: txn.ColumnUse{Read: ids{1, 3}}, legacy: true},
			{sql: "INSERT INTO dead_letters(" + dlq + ") (k, _deliver_count) VALUES (1, 2)", use: txn.ColumnUse{Read: ids{1}, Written: ids{1}, Defaults: ids{2, 3, 5}, Generated: ids{4}}, legacy: true},
			{sql: "INSERT INTO dead_letters(" + dlq + ") (k, e) VALUES (1, 2) RETURNING e, _dead_letter_reason", use: txn.ColumnUse{Read: ids{1, 3}, Written: ids{1, 3}, Defaults: ids{2, 5}, Generated: ids{4}}, legacy: true},
		} {
			if c.stream && kind != catalog.KindStream && kind != catalog.KindEvent {
				continue
			}
			if c.legacy && kind == catalog.KindEvent {
				continue
			}
			if c.event && kind != catalog.KindEvent {
				continue
			}
			u := &usedEvents{}
			useTables(u, bindEventsPlan(t, newEventsCatalog(t, kind), c.sql))
			slices.Sort(u.use.Read)
			if !slices.Equal(u.use.Read, c.use.Read) || !slices.Equal(u.use.Written, c.use.Written) || !slices.Equal(u.use.Defaults, c.use.Defaults) || !slices.Equal(u.use.Generated, c.use.Generated) {
				t.Errorf("%s: %s: uses %+v, want %+v", kind, c.sql, u.use, c.use)
			}
			if !slices.Equal(u.links, c.links) {
				t.Errorf("%s: %s: uses the LINKs %v, want %v", kind, c.sql, u.links, c.links)
			}
			if !strings.HasPrefix(c.sql, "EMIT") && u.defs == 0 {
				t.Errorf("%s: %s: uses no definition of public.ev", kind, c.sql)
			}
		}
	}
}

// bindEventsPlan returns the plan of the statement sql bound with the
// catalog c.
func bindEventsPlan(t *testing.T, c eventsCatalog, sql string) plan.Plan {
	t.Helper()
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	s, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{})
	if err != nil {
		t.Fatalf("bind %q: %v", sql, err)
	}
	return plan.Build(s.Statement)
}

func TestExplainEmitEventRecordsColumnAndNominalTypeUses(t *testing.T) {
	cat := newEventsCatalog(t, catalog.KindEvent)
	ev := cat.events.(*catalog.Event)
	nom := types.NominalOf(types.NominalTarget{ID: 42, Schema: "public", Name: "tag"}, types.Of(types.String))
	ev.Columns = slices.Clone(ev.Columns)
	ev.Columns[1].Type = nom
	ev.Columns[1].Default = &catalog.Expression{SQL: "'x'"}

	u := &usedEvents{}
	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	p := bindEventsPlan(t, cat, "EXPLAIN EMIT INTO ev (k, e) VALUES (1, 2) RETURNING e").(*plan.Explain)
	if _, err := explain(u, acct, p); err != nil {
		t.Fatalf("explain: %v", err)
	}
	slices.Sort(u.use.Read)
	if !slices.Equal(u.use.Read, []catalog.ColumnID{1, 3}) || !slices.Equal(u.use.Written, []catalog.ColumnID{1, 3}) || !slices.Equal(u.use.Defaults, []catalog.ColumnID{2, 5}) || !slices.Equal(u.use.Generated, []catalog.ColumnID{4}) {
		t.Fatalf("EXPLAIN EMIT INTO ev uses = %+v, want Read=[1 3] Written=[1 3] Defaults=[2 5] Generated=[4]", u.use)
	}
	if !slices.Contains(u.types, "public.tag") {
		t.Fatalf("EXPLAIN EMIT INTO ev recorded nominal types = %v, want public.tag", u.types)
	}
}

func TestExplainAndSelectEventRecordColumnAndNominalTypeUses(t *testing.T) {
	cat := newEventsCatalog(t, catalog.KindEvent)
	ev := cat.events.(*catalog.Event)
	nom := types.NominalOf(types.NominalTarget{ID: 42, Schema: "public", Name: "tag"}, types.Of(types.String))
	ev.Columns = slices.Clone(ev.Columns)
	ev.Columns[1].Type = nom

	acct := account.NewRequest(t.Context(), tenant.Key{}, account.User).Transaction(func() error { return nil }).Statement()
	runUse := func(sql string) *usedEvents {
		t.Helper()
		u := &usedEvents{}
		p := bindEventsPlan(t, cat, sql)
		if exp, ok := p.(*plan.Explain); ok {
			if _, err := explain(u, acct, exp); err != nil {
				t.Fatalf("explain %q: %v", sql, err)
			}
		} else {
			useTables(u, p)
		}
		slices.Sort(u.use.Read)
		return u
	}

	uExec := runUse("SELECT k, v FROM ev WHERE e IS NULL")
	uExp := runUse("EXPLAIN SELECT k, v FROM ev WHERE e IS NULL")
	for label, u := range map[string]*usedEvents{"useTables": uExec, "EXPLAIN": uExp} {
		if u.defs == 0 {
			t.Errorf("%s recorded no definition use of public.ev", label)
		}
		if !slices.Equal(u.use.Read, []catalog.ColumnID{1, 2, 3}) {
			t.Errorf("%s Read = %v, want [1 2 3]", label, u.use.Read)
		}
		if !slices.Contains(u.types, "public.tag") {
			t.Errorf("%s types = %v, want public.tag", label, u.types)
		}
	}
}
