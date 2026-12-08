package plan

import (
	"errors"
	"testing"

	"github.com/osmiadb/osmia/internal/dberr"
	"github.com/osmiadb/osmia/internal/gen/defs/reasons"
	"github.com/osmiadb/osmia/internal/queryprocessor/catalog"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/bind"
	"github.com/osmiadb/osmia/internal/queryprocessor/sql/syntax"
	"github.com/osmiadb/osmia/internal/queryprocessor/types"
	"github.com/osmiadb/osmia/internal/queryprocessor/types/tenant"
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
func deadLetterPageOf(t *testing.T, tn tenant.ID, sql string) (*PagePlan, error) {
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
	tn, err := tenant.Of(types.StringValue("acme"), "")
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

// A paginated Query of dead_letters() without a tenant ID reads the DLQ of
// one tenant only when WHERE pins the tenant, as a read of a Stream does.
// A read that is not paginated reads every tenant, unless WHERE pins one.
func TestAQueryOfDeadLettersWithoutATenantPinsOne(t *testing.T) {
	for _, c := range []struct {
		sql    string
		pinned bool
	}{
		{"SELECT type FROM dead_letters(w) WHERE tenant IS NULL ORDER BY dead_lettered_at", true},
		{"SELECT type FROM dead_letters(public.w) AS d WHERE d.tenant = 'acme' ORDER BY type", true},
		{"SELECT type FROM dead_letters(w) ORDER BY dead_lettered_at", false},
		{"SELECT type FROM dead_letters(w) WHERE tenant = type ORDER BY dead_lettered_at", false},
	} {
		p, err := deadLetterPageOf(t, tenant.ID{}, c.sql)
		if !c.pinned {
			if e, ok := errors.AsType[*dberr.Error](err); !ok || e.Reason() != reasons.InvalidRequest {
				t.Errorf("%s: %v, want INVALID_REQUEST", c.sql, err)
			}
			continue
		}
		if err != nil || !p.DeadLetters.Scan.Pinned {
			t.Errorf("%s: %+v, %v, want a read of one tenant", c.sql, p, err)
		}
	}
	sql := "SELECT * FROM dead_letters(w) WHERE tenant IS NULL"
	parsed, perr := syntax.Parse(sql)
	if perr != nil {
		t.Fatal(perr)
	}
	c := oneConsumer{oneStream{catalog.NewStream(40)}, &catalog.Consumer{ID: 41, Stream: 40, Filter: "#"}}
	s, err := bind.Bind(parsed, bind.Catalog{Uses: c, Reads: c}, bind.Request{Query: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(Reads(Build(s.Statement))) != 0 {
		t.Errorf("%s has the reads %v, want none, as EXPLAIN shows none", sql, Reads(Build(s.Statement)))
	}
}
