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

// oneConsumer is a catalog with the namespace public, the Stream ev, and
// its Consumer w.
type oneConsumer struct {
	oneStream
	c *catalog.Consumer
}

func (c oneConsumer) Name(ns catalog.ObjectID, name string) (catalog.NameTarget, bool, error) {
	if ns == catalog.PublicID && name == "w" {
		return c.c.Object(), true, nil
	}
	return c.oneStream.Name(ns, name)
}

func (c oneConsumer) Descriptor(id catalog.ObjectID) (catalog.Descriptor, bool, error) {
	if id == c.c.ID {
		return c.c, true, nil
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
	c := oneConsumer{oneStream{catalog.NewStream(40)}, &catalog.Consumer{ID: 41, Stream: 40, Filter: "#"}}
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
		{"SELECT type FROM dead_letters(w) ORDER BY dead_lettered_at", ForwardKeyOrder, 0, 1},
		{"SELECT type FROM dead_letters(w) ORDER BY dead_lettered_at DESC", ReverseKeyOrder, 0, 1},
		{"SELECT type FROM dead_letters(w) ORDER BY tenant, dead_lettered_at", ForwardKeyOrder, 1, 2},
		{"SELECT type FROM dead_letters(w) ORDER BY dead_lettered_at, event_id", ForwardKeyOrder, 0, 1},
		{"SELECT type FROM dead_letters(w) ORDER BY dead_lettered_at, event_id DESC", NoKeyOrder, 0, 1},
		{"SELECT type FROM dead_letters(w) ORDER BY seq", NoKeyOrder, -1, 1},
		{"SELECT type FROM dead_letters(w) ORDER BY event_id", NoKeyOrder, -1, 0},
		{"SELECT type FROM dead_letters(w) ORDER BY dead_lettered_at, type", NoKeyOrder, 0, 2},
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
		"SELECT type FROM dead_letters(w) WHERE tenant IS NULL ORDER BY dead_lettered_at",
		"SELECT type FROM dead_letters(public.w) AS d WHERE d.tenant = 'acme' ORDER BY type",
		"SELECT type FROM dead_letters(w) ORDER BY dead_lettered_at",
	} {
		p, err := deadLetterPageOf(t, tenant.Key{}, sql)
		if err != nil || p.DeadLetters.Scan.Source.Every || p.DeadLetters.Scan.Source.Tenant != (tenant.Key{}) {
			t.Errorf("%s: %+v, %v, want a read of the events with no tenant", sql, p, err)
		}
	}
	c := oneConsumer{oneStream{catalog.NewStream(40)}, &catalog.Consumer{ID: 41, Stream: 40, Filter: "#"}}
	for sql, every := range map[string]bool{
		"SELECT * FROM dead_letters(w) WHERE tenant IS NULL":                 false,
		"CROSS TENANT SELECT * FROM dead_letters(w) WHERE tenant = 'acme'": true,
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
		if got, want := formatReads(Reads(pl)), "CONSUMER public.w DEAD_LETTERED_AT ()"; got != want {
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
	c := oneConsumer{oneStream{catalog.NewStream(40)}, &catalog.Consumer{ID: 41, Stream: 40, Filter: "#"}}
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
		{sql: "REDRIVE CONSUMER w", redrive: true, reads: "CONSUMER public.w DEAD_LETTERED_AT ()"},
		{sql: "REDRIVE CONSUMER w WHERE dead_lettered_at >= $p1 AND dead_lettered_at < $p2 LIMIT 5", lower: 1, upper: 1, redrive: true, limit: true, reads: "CONSUMER public.w DEAD_LETTERED_AT (dead_lettered_at)"},
		{sql: "REDRIVE CONSUMER public.w WHERE dead_lettered_at BETWEEN $p1 AND $p2 AND type = 'x'", lower: 1, upper: 1, redrive: true, reads: "CONSUMER public.w DEAD_LETTERED_AT (dead_lettered_at)"},
		{sql: "REDRIVE CONSUMER w WHERE $p1 = dead_lettered_at", lower: 1, upper: 1, redrive: true, reads: "CONSUMER public.w DEAD_LETTERED_AT (dead_lettered_at)"},
		{sql: "REDRIVE CONSUMER w WHERE dead_lettered_at > emitted_at OR dead_lettered_at < $p1", redrive: true, reads: "CONSUMER public.w DEAD_LETTERED_AT ()"},
		{sql: "REDRIVE CONSUMER w WHERE type IN (SELECT type FROM ev WHERE seq = 1)", subqueries: 1, redrive: true, reads: "CONSUMER public.w DEAD_LETTERED_AT (); STREAM public.ev EVENT_SEQ (seq)"},
		{sql: "DELETE FROM dead_letters(w) WHERE dead_lettered_at <= $p1 LIMIT $p2 RETURNING type", upper: 1, limit: true, returned: true, reads: "CONSUMER public.w DEAD_LETTERED_AT (dead_lettered_at)"},
		{sql: "DELETE FROM dead_letters(w) WHERE EXISTS (SELECT 1 FROM ev WHERE ev.seq = dead_letters.seq)", subqueries: 1, reads: "CONSUMER public.w DEAD_LETTERED_AT (); STREAM public.ev EVENT_SEQ (seq)"},
	} {
		p, err := dlqWriteOf(t, tn, c.sql)
		if err != nil {
			t.Errorf("%s: %v", c.sql, err)
			continue
		}
		var m DeadLetterMatch
		returned := false
		switch p := p.(type) {
		case *RedriveConsumer:
			m = p.DeadLetterMatch
		case *DeleteDeadLetters:
			m, returned = p.DeadLetterMatch, p.Items != nil
		}
		_, redrive := p.(*RedriveConsumer)
		if redrive != c.redrive || len(m.Lower) != c.lower || len(m.Upper) != c.upper || (m.Limit != nil) != c.limit || returned != c.returned {
			t.Errorf("%s: the plan %T has %d lower and %d upper bounds, the LIMIT %v, and RETURNING %v", c.sql, p, len(m.Lower), len(m.Upper), m.Limit, returned)
		}
		if id, has := m.Source.Tenant.Get(); !has || id != "acme" || m.Source.Every || m.Source.Consumer.ID != 41 {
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
		{"REDRIVE CONSUMER w WHERE type", reasons.TypeMismatch},
		{"REDRIVE CONSUMER w LIMIT 'x'", reasons.TypeMismatch},
		{"DELETE FROM dead_letters(w) LIMIT TRUE", reasons.TypeMismatch},
		{"REDRIVE CONSUMER ev", reasons.ObjectNotFound},
		{"DELETE FROM dead_letters(other.w)", reasons.ObjectNotFound},
	} {
		_, err := dlqWriteOf(t, tenant.Key{}, c.sql)
		if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != c.reason {
			t.Errorf("%s: %v, want %s", c.sql, err, c.reason.Reason())
		}
	}
	p, err := dlqWriteOf(t, tenant.Key{}, "DELETE FROM dead_letters(w) RETURNING type, dead_lettered_at AS at, redrive_count + 1 AS n")
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, col := range p.(*DeleteDeadLetters).Columns {
		names = append(names, col.Name+" "+col.Type.String())
	}
	if want := []string{"type STRING", "at TIMESTAMP", "n UINT64"}; !slices.Equal(names, want) {
		t.Errorf("the columns of RETURNING are %q, want %q", names, want)
	}
}
