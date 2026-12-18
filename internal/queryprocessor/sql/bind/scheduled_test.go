package bind

import (
	"testing"

	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// streamAndTable is a catalog with the namespace public, its Stream ev with
// TENANT KEY, its Stream gev without TENANT KEY, and its table t.
type streamAndTable struct {
	s, g *catalog.Stream
	t    *catalog.Table
}

func (c streamAndTable) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns == catalog.PublicID && name == "ev":
		return c.s.Object(), true, nil
	case ns == catalog.PublicID && name == "gev":
		return c.g.Object(), true, nil
	case ns == catalog.PublicID && name == "t":
		return c.t.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c streamAndTable) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	for _, d := range []catalog.Descriptor{c.s, c.g, c.t} {
		if d.Object().ID == id {
			return d, true, nil
		}
	}
	return nil, false, nil
}

// bindScheduled binds sql on a catalog with the Streams ev and gev and the
// table t, as a statement of a request with the tenant ID tn, a Query when
// query is true.
func bindScheduled(t *testing.T, sql string, tn tenant.Key, query bool) (Statement, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	ev := catalog.NewStream(40)
	ev.Schema = catalog.EventSchema{
		ColumnSchema: catalog.ColumnSchema{
			Columns:      []catalog.Column{{ID: 1, Name: "tn", Type: typestest.Tenant(types.Of(types.String))}, {ID: 2, Name: "n", Type: types.Of(types.Int64)}},
			MaxColumnID:  2,
			TenantColumn: 1,
			TenantType:   typestest.TenantTypeID,
		},
	}
	gev := catalog.NewStream(41)
	gev.Schema = catalog.EventSchema{ColumnSchema: catalog.ColumnSchema{Columns: []catalog.Column{{ID: 1, Name: "n", Type: types.Of(types.Int64)}}, MaxColumnID: 1}}
	c := streamAndTable{s: ev, g: gev, t: items(t)}
	b, err := Bind(p, Catalog{Uses: c, Reads: c}, Request{Scope: ScopeOf(tn), Query: query})
	return b.Statement, err
}

// scheduled_events takes the name of a Stream, with or without its
// namespace, and gives the system columns of the events, _receipt, which is
// not Nullable, and then the columns of the events. The item has the name
// that AS gives, or the name of the function. It reads the events of the
// tenant of the request of a Stream with TENANT KEY, the events of a Stream
// without it in a request without a tenant, or the events of every tenant
// in a CROSS TENANT query, as FROM <stream> does.
func TestScheduledEventsReadsTheStreamThatItsArgumentNames(t *testing.T) {
	acme, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql   string
		tn    tenant.Key
		query bool
		every bool
		id    catalog.ObjectID
		cols  int
	}{
		{"CROSS TENANT SELECT * FROM scheduled_events(ev)", tenant.Key{}, true, true, 40, 2},
		{"SELECT * FROM scheduled_events(gev)", tenant.Key{}, true, false, 41, 1},
		{"SELECT x._receipt, x._seq FROM scheduled_events(public.gev) AS x", tenant.Key{}, false, false, 41, 1},
		{"SELECT ev._receipt, tn FROM scheduled_events(ev)", acme, true, false, 40, 2},
	} {
		st, err := bindScheduled(t, c.sql, c.tn, c.query)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		q := st.(*Select).Query
		src, ok := q.From[0].Source.(*ScheduledEvents)
		if !ok {
			t.Fatalf("%s: the source is %T, want *ScheduledEvents", c.sql, q.From[0].Source)
		}
		if src.Stream.ID != c.id || src.Stream.Every != c.every || src.Stream.Tenant != (tenant.Key{}) {
			t.Errorf("%s: the source reads %+v, want the Stream %d with every tenant %v and no tenant", c.sql, src.Stream.StreamRef, c.id, c.every)
		}
		cols := q.From[0].Columns
		r := catalog.ReceiptColumn
		if len(cols) != r+1+c.cols || cols[r].Name != "_receipt" || cols[r].Type.String() != "STRING" || cols[0].Name != "_event_id" {
			t.Errorf("%s: the item has the columns %v, want the system columns of the events, _receipt STRING, and the %d columns of the events", c.sql, cols, c.cols)
		}
	}
}

// The argument of scheduled_events is the name of a Stream or a Queue, and
// not an expression: another argument fails with TYPE_MISMATCH. A name of
// no Stream fails with OBJECT_NOT_FOUND, also the name of a table, and
// another number of arguments with SQL_SYNTAX. A request out of the
// partition of the events fails with INVALID_REQUEST.
func TestTheArgumentOfScheduledEventsIsTheNameOfAStream(t *testing.T) {
	acme, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql   string
		tn    tenant.Key
		query bool
		want  reasons.Error
	}{
		{"SELECT 1 FROM scheduled_events('ev')", tenant.Key{}, false, reasons.TypeMismatch},
		{"SELECT 1 FROM scheduled_events($p1)", tenant.Key{}, false, reasons.TypeMismatch},
		{"SELECT 1 FROM scheduled_events(a.b.ev)", tenant.Key{}, false, reasons.TypeMismatch},
		{"SELECT 1 FROM scheduled_events(nope)", tenant.Key{}, false, reasons.ObjectNotFound},
		{"SELECT 1 FROM scheduled_events(t)", tenant.Key{}, false, reasons.ObjectNotFound},
		{"SELECT 1 FROM scheduled_events(nope.ev)", tenant.Key{}, false, reasons.ObjectNotFound},
		{"SELECT 1 FROM scheduled_events(ev, ev)", tenant.Key{}, false, reasons.SqlSyntax},
		{"SELECT 1 FROM scheduled_events()", tenant.Key{}, false, reasons.SqlSyntax},
		{"SELECT 1 FROM scheduled_events(ev)", tenant.Key{}, false, reasons.InvalidRequest},
		{"SELECT 1 FROM scheduled_events(gev)", acme, false, reasons.InvalidRequest},
		{"CROSS TENANT SELECT 1 FROM scheduled_events(gev)", tenant.Key{}, true, reasons.InvalidRequest},
	} {
		if _, err := bindScheduled(t, c.sql, c.tn, c.query); reasonOf(err) != c.want {
			t.Errorf("%s: %v, want %v", c.sql, err, c.want)
		}
	}
}
