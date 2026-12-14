package plan

import (
	"errors"
	"slices"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/typestest"
)

// oneConsumer is a catalog with the namespace public, the Streams of
// oneStream, the Consumer w of ev, and the Consumer gw of gev.
type oneConsumer struct {
	oneStream
	c, g *catalog.Consumer
}

// newOneConsumer returns the catalog of oneConsumer.
func newOneConsumer() oneConsumer {
	return oneConsumer{newOneStream(), &catalog.Consumer{ID: 42, Stream: 40}, &catalog.Consumer{ID: 43, Stream: 41}}
}

func (c oneConsumer) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.PublicID && name == "w" {
		return c.c.Object(), true, nil
	}
	if ns == catalog.PublicID && name == "gw" {
		return c.g.Object(), true, nil
	}
	return c.oneStream.Name(ns, name)
}

func (c oneConsumer) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	for _, d := range []catalog.Descriptor{c.c, c.g} {
		if d.Object().ID == id {
			return d, true, nil
		}
	}
	return c.oneStream.Descriptor(id)
}

// deadLetterPageOf binds the paginated SELECT sql of the DLQ of w, as a
// Query with the tenant ID tn, and returns its plan.
func deadLetterPageOf(t *testing.T, tn tenant.Key, sql string) (*PagePlan, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := newOneConsumer()
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{Tenant: tn, Query: true, Paginated: true})
	if err != nil {
		return nil, err
	}
	return Build(s.Statement).(*Select).Page, nil
}

// A paginated SELECT of dead_letters() reads the DLQ in the order of its
// keys when its ORDER BY, after event_id that the bind adds, is
// dead_lettered_at and then event_id in one direction, with tenant, which
// has one value in the read, anywhere. Each other ORDER BY reads every
// event.
func TestAPaginatedSelectOfDeadLettersReadsByKeyOnlyInTheOrderOfDeadLetteredAt(t *testing.T) {
	tn, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql          string
		order        KeyOrder
		atKey, idKey int
	}{
		{"SELECT typ FROM dead_letters(w) ORDER BY _dead_lettered_at", ForwardKeyOrder, 0, 1},
		{"SELECT typ FROM dead_letters(w) ORDER BY _dead_lettered_at DESC", ReverseKeyOrder, 0, 1},
		{"SELECT typ FROM dead_letters(w) ORDER BY tn, _dead_lettered_at", ForwardKeyOrder, 1, 2},
		{"SELECT typ FROM dead_letters(w) ORDER BY _dead_lettered_at, _event_id", ForwardKeyOrder, 0, 1},
		{"SELECT typ FROM dead_letters(w) ORDER BY _dead_lettered_at, _event_id DESC", NoKeyOrder, 0, 1},
		{"SELECT typ FROM dead_letters(w) ORDER BY _seq", NoKeyOrder, -1, 1},
		{"SELECT typ FROM dead_letters(w) ORDER BY _event_id", NoKeyOrder, -1, 0},
		{"SELECT typ FROM dead_letters(w) ORDER BY _dead_lettered_at, typ", NoKeyOrder, 0, 2},
	} {
		p, err := deadLetterPageOf(t, tn, c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		d := p.DeadLetters
		if d == nil || p.KeyOrder != c.order || d.AtKey != c.atKey || d.IDKey != c.idKey {
			t.Errorf("%s: the page plan reads %+v in the order %d, want the DLQ in the order %d, dead_lettered_at at %d, and event_id at %d", c.sql, d, p.KeyOrder, c.order, c.atKey, c.idKey)
		}
	}
}

// A Query of dead_letters() without a tenant reads the DLQ of the events
// with no tenant, also when it is paginated, whatever its WHERE says of the
// tenant: WHERE narrows no read to one tenant. A CROSS TENANT query reads
// the DLQ of every tenant, and its read has no range either.
func TestAQueryOfDeadLettersWithoutATenantReadsTheEventsWithNoTenant(t *testing.T) {
	for _, sql := range []string{
		"SELECT typ FROM dead_letters(gw) WHERE typ IS NULL ORDER BY _dead_lettered_at",
		"SELECT typ FROM dead_letters(public.gw) AS d WHERE d.typ = 'acme' ORDER BY typ",
		"SELECT typ FROM dead_letters(gw) ORDER BY _dead_lettered_at",
	} {
		p, err := deadLetterPageOf(t, tenant.Key{}, sql)
		if err != nil || p.DeadLetters.Scan.Source.Every || p.DeadLetters.Scan.Source.Tenant != (tenant.Key{}) {
			t.Errorf("%s: %+v, %v, want a read of the events with no tenant", sql, p, err)
		}
	}
	c := newOneConsumer()
	for sql, every := range map[string]bool{
		"SELECT * FROM dead_letters(gw) WHERE typ IS NULL":             false,
		"CROSS TENANT SELECT * FROM dead_letters(w) WHERE typ = 'acme'": true,
	} {
		parsed, perr := syntax.Parse(sql)
		if perr != nil {
			t.Fatal(perr)
		}
		s, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Query: true})
		if err != nil {
			t.Fatal(err)
		}
		pl := Build(s.Statement)
		want := "CONSUMER public.gw DEAD_LETTERED_AT ()"
		if every {
			want = "CONSUMER public.w DEAD_LETTERED_AT ()"
		}
		if got := formatReads(Reads(pl)); got != want {
			t.Errorf("%s has the reads %q, want %q", sql, got, want)
		}
		if scan := pl.(*Select).Runs()[0].Root; !hasEveryDLQ(scan, every) {
			t.Errorf("%s: the DLQ read of every tenant is not %t", sql, every)
		}
	}
}

// hasEveryDLQ reports whether the plan under n reads a DLQ whose read of
// every tenant is every.
func hasEveryDLQ(n Node, every bool) bool {
	if d, ok := n.(*DeadLetterScan); ok {
		return d.Source.Every == every
	}
	for _, in := range n.Inputs() {
		if hasEveryDLQ(in, every) {
			return true
		}
	}
	return false
}

// dlqWriteOf binds the statement sql of a transaction with the tenant ID tn
// on the DLQ of w, and returns its plan.
func dlqWriteOf(t *testing.T, tn tenant.Key, sql string) (Plan, error) {
	t.Helper()
	p, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatalf("parse %q: %v", sql, perr)
	}
	c := newOneConsumer()
	s, err := bind.Bind(p, bind.Catalog{Uses: c, Reads: c}, bind.Request{Tenant: tn})
	if err != nil {
		return nil, err
	}
	return Build(s.Statement), nil
}

// A REDRIVE and a DELETE FROM dead_letters() read the DLQ of the tenant of
// the transaction in the order of its keys, from the bounds that the terms of
// WHERE give dead_lettered_at with a value fixed for the statement. EXPLAIN
// shows the read of the DLQ first, as a read of the Consumer with the key
// DEAD_LETTERED_AT and no path, and then the reads of their subqueries.
func TestAWriteOfTheDLQNarrowsByDeadLetteredAt(t *testing.T) {
	tn, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql             string
		lower, upper    int
		subqueries      int
		redrive         bool
		limit, returned bool
		reads           string
	}{
		{sql: "REDRIVE FROM dead_letters(w)", redrive: true, reads: "CONSUMER public.w DEAD_LETTERED_AT ()"},
		{sql: "REDRIVE FROM dead_letters(w) WHERE _dead_lettered_at >= $p1 AND _dead_lettered_at < $p2 LIMIT 5", lower: 1, upper: 1, redrive: true, limit: true, reads: "CONSUMER public.w DEAD_LETTERED_AT (_dead_lettered_at)"},
		{sql: "REDRIVE FROM dead_letters(public.w) WHERE _dead_lettered_at BETWEEN $p1 AND $p2 AND typ = 'x'", lower: 1, upper: 1, redrive: true, reads: "CONSUMER public.w DEAD_LETTERED_AT (_dead_lettered_at)"},
		{sql: "REDRIVE FROM dead_letters(w) WHERE $p1 = _dead_lettered_at", lower: 1, upper: 1, redrive: true, reads: "CONSUMER public.w DEAD_LETTERED_AT (_dead_lettered_at)"},
		{sql: "REDRIVE FROM dead_letters(w) WHERE _dead_lettered_at > _emitted_at OR _dead_lettered_at < $p1", redrive: true, reads: "CONSUMER public.w DEAD_LETTERED_AT ()"},
		{sql: "REDRIVE FROM dead_letters(w) WHERE typ IN (SELECT typ FROM ev WHERE _seq = 1)", subqueries: 1, redrive: true, reads: "CONSUMER public.w DEAD_LETTERED_AT (); STREAM public.ev EVENT_SEQ (_seq)"},
		{sql: "DELETE FROM dead_letters(w) WHERE _dead_lettered_at <= $p1 LIMIT $p2 RETURNING typ", upper: 1, limit: true, returned: true, reads: "CONSUMER public.w DEAD_LETTERED_AT (_dead_lettered_at)"},
		{sql: "DELETE FROM dead_letters(w) WHERE EXISTS (SELECT 1 FROM ev WHERE ev._seq = w._seq)", subqueries: 1, reads: "CONSUMER public.w DEAD_LETTERED_AT (); STREAM public.ev EVENT_SEQ (_seq)"},
	} {
		p, err := dlqWriteOf(t, tn, c.sql)
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
		var m DeadLetterMatch
		returned := false
		switch p := p.(type) {
		case *Redrive:
			m, returned = p.DeadLetterMatch, p.Items != nil
		case *DeleteDeadLetters:
			m, returned = p.DeadLetterMatch, p.Items != nil
		}
		_, redrive := p.(*Redrive)
		if redrive != c.redrive || len(m.Keys.Lower) != c.lower || len(m.Keys.Upper) != c.upper || (m.Limit != nil) != c.limit || returned != c.returned {
			t.Errorf("%s: the plan %T has %d lower and %d upper bounds, the LIMIT %v, and RETURNING %v", c.sql, p, len(m.Keys.Lower), len(m.Keys.Upper), m.Limit, returned)
		}
		if id, has := m.Source.Tenant.Get(); !has || id != "acme" || m.Source.Every || m.Source.ID != 42 {
			t.Errorf("%s: the plan reads the DLQ %+v, want the DLQ of w for the tenant acme", c.sql, m.Source)
		}
		if got := len(Subqueries(p)); got != c.subqueries {
			t.Errorf("%s: the plan has %d subqueries, want %d", c.sql, got, c.subqueries)
		}
		if got := formatReads(Reads(p)); got != c.reads {
			t.Errorf("%s: EXPLAIN shows the reads %q, want %q", c.sql, got, c.reads)
		}
	}
}

// The argument of DELETE FROM dead_letters() is the name of a Consumer, with
// or without its namespace: an expression fails with TYPE_MISMATCH. WHERE
// takes BOOL, and LIMIT takes INT64. RETURNING names its columns as the
// items of a SELECT do.
func TestAWriteOfTheDLQRefusesPartsOfAnotherKind(t *testing.T) {
	for _, c := range []struct {
		sql    string
		reason reasons.Error
	}{
		{"DELETE FROM dead_letters(1)", reasons.TypeMismatch},
		{"DELETE FROM dead_letters(a.b.c)", reasons.TypeMismatch},
		{"DELETE FROM dead_letters(lower('w'))", reasons.TypeMismatch},
		{"REDRIVE FROM dead_letters(gw) WHERE typ", reasons.TypeMismatch},
		{"REDRIVE FROM dead_letters(gw) LIMIT 'x'", reasons.TypeMismatch},
		{"DELETE FROM dead_letters(gw) LIMIT TRUE", reasons.TypeMismatch},
		{"REDRIVE FROM dead_letters(ev)", reasons.ObjectNotFound},
		{"REDRIVE FROM dead_letters(1)", reasons.TypeMismatch},
		{"DELETE FROM dead_letters(other.gw)", reasons.ObjectNotFound},
	} {
		_, err := dlqWriteOf(t, tenant.Key{}, c.sql)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != c.reason {
			t.Errorf("%s: %v, want %s", c.sql, err, c.reason.Reason())
		}
	}
	p, err := dlqWriteOf(t, tenant.Key{}, "DELETE FROM dead_letters(gw) RETURNING typ, _dead_lettered_at AS at, _redrive_count + 1 AS n")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, col := range p.(*DeleteDeadLetters).Columns {
		names = append(names, col.Name+" "+col.Type.String())
	}
	if want := []string{"typ STRING", "at TIMESTAMP", "n UINT64"}; !slices.Equal(names, want) {
		t.Errorf("the columns of RETURNING are %q, want %q", names, want)
	}
}

// A read of dead_letters(), a REDRIVE, and a DELETE FROM dead_letters()
// narrow their read of the DLQ by the terms of the outermost AND of WHERE:
// _event_id = <value> first, then _ordering_key = <value>, with the bounds
// of _dead_lettered_at, and then the bounds alone. A CROSS TENANT query also
// narrows to one tenant by <tenant key> = <value>. EXPLAIN shows the columns
// that narrow the read.
func TestAReadOfTheDLQNarrowsByItsKeys(t *testing.T) {
	tn, err := tenant.Of(typestest.TenantTypeID, types.StringValue("acme"), "")
	if err != nil {
		t.Fatal(err)
	}
	c := newOneConsumer()
	for _, x := range []struct {
		sql   string
		req   bind.Request
		reads string
	}{
		{sql: "SELECT * FROM dead_letters(w) WHERE _event_id = $p1", reads: "CONSUMER public.w DEAD_LETTERED_AT (_event_id)"},
		{sql: "SELECT * FROM dead_letters(w) WHERE _dead_lettered_at > $p2 AND _ordering_key = 'k' AND $p1 = _event_id", reads: "CONSUMER public.w DEAD_LETTERED_AT (_event_id)"},
		{sql: "SELECT * FROM dead_letters(w) WHERE _ordering_key = 'k1'", reads: "CONSUMER public.w DEAD_LETTERED_AT (_ordering_key)"},
		{sql: "SELECT * FROM dead_letters(w) WHERE _ordering_key = $p1 AND _dead_lettered_at >= $p2", reads: "CONSUMER public.w DEAD_LETTERED_AT (_ordering_key, _dead_lettered_at)"},
		{sql: "SELECT * FROM dead_letters(w) WHERE _dead_lettered_at < $p1", reads: "CONSUMER public.w DEAD_LETTERED_AT (_dead_lettered_at)"},
		{sql: "SELECT * FROM dead_letters(w) WHERE _ordering_key = 'k1' OR _event_id = $p1", reads: "CONSUMER public.w DEAD_LETTERED_AT ()"},
		{sql: "SELECT * FROM dead_letters(w) WHERE _ordering_key IN ('k1') AND _event_id <> $p1", reads: "CONSUMER public.w DEAD_LETTERED_AT ()"},
		{sql: "SELECT * FROM dead_letters(w) WHERE _ordering_key = typ", reads: "CONSUMER public.w DEAD_LETTERED_AT ()"},
		{sql: "REDRIVE FROM dead_letters(w) WHERE _ordering_key = 'k1' LIMIT 1", reads: "CONSUMER public.w DEAD_LETTERED_AT (_ordering_key)"},
		{sql: "REDRIVE FROM dead_letters(w) AS d WHERE d._ordering_key = 'k1' AND d._dead_lettered_at BETWEEN $p1 AND $p2", reads: "CONSUMER public.w DEAD_LETTERED_AT (_ordering_key, _dead_lettered_at)"},
		{sql: "DELETE FROM dead_letters(w) AS d WHERE d._event_id = $p1 RETURNING d.typ", reads: "CONSUMER public.w DEAD_LETTERED_AT (_event_id)"},
		{sql: "CROSS TENANT SELECT * FROM dead_letters(w) WHERE tn = 'acme' AND _ordering_key = 'k'", req: bind.Request{Query: true}, reads: "CONSUMER public.w DEAD_LETTERED_AT (tn, _ordering_key)"},
		{sql: "CROSS TENANT SELECT * FROM dead_letters(w) WHERE tn <> 'acme' OR tn = 'beta'", req: bind.Request{Query: true}, reads: "CONSUMER public.w DEAD_LETTERED_AT ()"},
	} {
		req := x.req
		if !req.Query {
			req.Tenant = tn
		}
		parsed, perr := syntax.Parse(x.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", x.sql, perr)
		}
		s, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, req)
		if err != nil {
			t.Errorf("%s: %v", x.sql, err)
			continue
		}
		if got := formatReads(Reads(Build(s.Statement))); got != x.reads {
			t.Errorf("%s: EXPLAIN shows the reads %q, want %q", x.sql, got, x.reads)
		}
	}
}

// An item of ORDER BY that is an expression has no slot, and neither has
// the column of TENANT KEY of events with no TENANT KEY. A paginated SELECT
// of the events of a Stream, of scheduled_events(), of dead_letters(), and
// of unsettled_events() keeps such an item in its order: over events with
// no TENANT KEY, the item orders the rows, so the read takes every event
// and does not read in the order of its keys. Without the item, the same
// ORDER BY reads in the order of the keys.
func TestAnExpressionInOrderByOfEventsWithNoTenantOrdersTheRows(t *testing.T) {
	for _, c := range []struct {
		sql   string
		order KeyOrder
	}{
		{"SELECT typ FROM gev ORDER BY _seq", ForwardKeyOrder},
		{"SELECT typ FROM gev ORDER BY lower(typ), _seq", NoKeyOrder},
		{"SELECT typ FROM gev ORDER BY lower(typ) DESC", NoKeyOrder},
		{"SELECT typ FROM scheduled_events(gev) ORDER BY _visible_at", ForwardKeyOrder},
		{"SELECT typ FROM scheduled_events(gev) ORDER BY lower(typ), _visible_at", NoKeyOrder},
		{"SELECT typ FROM dead_letters(gw) ORDER BY _dead_lettered_at DESC", ReverseKeyOrder},
		{"SELECT typ FROM dead_letters(gw) ORDER BY lower(typ) DESC, _dead_lettered_at DESC", NoKeyOrder},
		{"SELECT typ FROM unsettled_events(gw) ORDER BY _seq", ForwardKeyOrder},
		{"SELECT typ FROM unsettled_events(gw) ORDER BY lower(typ), _seq", NoKeyOrder},
		{"SELECT typ FROM unsettled_events(gw) ORDER BY typ || 'x' DESC, _seq DESC", NoKeyOrder},
		{"SELECT typ FROM unsettled_events(gw) WHERE _state != 'PENDING' ORDER BY _due_at", ForwardKeyOrder},
		{"SELECT typ FROM unsettled_events(gw) WHERE _state != 'PENDING' ORDER BY lower(typ), _due_at", NoKeyOrder},
	} {
		p, perr := syntax.Parse(c.sql)
		if perr != nil {
			t.Fatalf("parse %q: %v", c.sql, perr)
		}
		cat := newOneConsumer()
		s, err := bind.Bind(p, bind.Catalog{Uses: cat, Reads: cat}, bind.Request{Query: true, ReadOnly: true, Paginated: true})
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if got := Build(s.Statement).(*Select).Page.KeyOrder; got != c.order {
			t.Errorf("%s: the page reads in the order %d, want %d", c.sql, got, c.order)
		}
	}
}
