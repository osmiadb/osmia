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

// streamAndTable is a catalog with the namespace public, its Stream ev, and
// its table t.
type streamAndTable struct {
	s *catalog.Stream
	t *catalog.Table
}

func (c streamAndTable) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	switch {
	case ns == catalog.NoNamespace && name == catalog.PublicName:
		return catalog.NameTarget{Kind: catalog.KindNamespace, ID: catalog.PublicID}, true, nil
	case ns == catalog.PublicID && name == "ev":
		return c.s.Object(), true, nil
	case ns == catalog.PublicID && name == "t":
		return c.t.Object(), true, nil
	}
	return catalog.NameTarget{}, false, nil
}

func (c streamAndTable) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if id == c.s.ID {
		return c.s, true, nil
	}
	if id == c.t.ID {
		return c.t, true, nil
	}
	return nil, false, nil
}

// bindScheduled binds sql on a catalog with the Stream ev and the table t,
// as a statement of a request with the tenant ID tn, a Query when query is
// true.
func bindScheduled(t *testing.T, sql string, tn tenant.Key, query bool) (Statement, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := streamAndTable{s: catalog.NewStream(40), t: items(t)}
	b, err := Bind(p, Catalog{Uses: c, Reads: c}, Request{Tenant: tn, Query: query})
	return b.Statement, err
}

// scheduled_events takes the name of a Stream, with or without its
// namespace, and gives the columns of the events and receipt, which is not
// Nullable. The item has the name that AS gives, or the name of the
// function. It reads the events of the tenant of the request, the events
// with no tenant without one, or the events of every tenant in a CROSS
// TENANT query, as FROM <stream> does.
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
	}{
		{"CROSS TENANT SELECT * FROM scheduled_events(ev)", tenant.Key{}, true, true},
		{"SELECT * FROM scheduled_events(ev)", tenant.Key{}, true, false},
		{"SELECT x.receipt, x.seq FROM scheduled_events(public.ev) AS x", tenant.Key{}, false, false},
		{"SELECT scheduled_events.receipt FROM scheduled_events(ev)", acme, true, false},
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
		if src.Stream.Def.ID != 40 || src.Stream.Every != c.every || src.Stream.Tenant != c.tn {
			t.Errorf("%s: the source reads %+v, want the Stream 40 with every tenant %v and the tenant %v", c.sql, src.Stream.StreamRef, c.every, c.tn)
		}
		cols := q.From[0].Columns
		if len(cols) != 11 || cols[10].Name != "receipt" || cols[10].Type.String() != "STRING" {
			t.Errorf("%s: the item has the columns %v, want the columns of the events and receipt STRING", c.sql, cols)
		}
	}
}

// The argument of scheduled_events is the name of a Stream, and not an
// expression: another argument fails with TYPE_MISMATCH. A name of no
// Stream fails with OBJECT_NOT_FOUND, also the name of a table, and another
// number of arguments with SQL_SYNTAX.
func TestTheArgumentOfScheduledEventsIsTheNameOfAStream(t *testing.T) {
	for _, c := range []struct {
		sql  string
		want reasons.Error
	}{
		{"SELECT 1 FROM scheduled_events('ev')", reasons.TypeMismatch},
		{"SELECT 1 FROM scheduled_events($p1)", reasons.TypeMismatch},
		{"SELECT 1 FROM scheduled_events(a.b.ev)", reasons.TypeMismatch},
		{"SELECT 1 FROM scheduled_events(nope)", reasons.ObjectNotFound},
		{"SELECT 1 FROM scheduled_events(t)", reasons.ObjectNotFound},
		{"SELECT 1 FROM scheduled_events(nope.ev)", reasons.ObjectNotFound},
		{"SELECT 1 FROM scheduled_events(ev, ev)", reasons.SqlSyntax},
		{"SELECT 1 FROM scheduled_events()", reasons.SqlSyntax},
	} {
		if _, err := bindScheduled(t, c.sql, tenant.Key{}, false); reasonOf(err) != c.want {
			t.Errorf("%s: %v, want %v", c.sql, err, c.want)
		}
	}
}
